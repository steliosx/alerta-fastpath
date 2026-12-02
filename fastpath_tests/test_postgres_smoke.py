"""Exercise the Fastpath HTTP API against a fresh, disposable PostgreSQL service."""

import os
import secrets
import unittest
from contextlib import closing
from urllib.parse import quote


@unittest.skipUnless(os.environ.get('FASTPATH_POSTGRES_SMOKE') == '1', 'requires disposable PostgreSQL opt-in')
class PostgresSmokeTest(unittest.TestCase):
    def setUp(self):
        import psycopg2

        from alerta.fastpath import create_app
        from alerta.models.enums import Scope
        from alerta.models.key import ApiKey

        password = os.environ.get('FASTPATH_SMOKE_PASSWORD')
        self.assertTrue(password, 'Set FASTPATH_SMOKE_PASSWORD to the disposable service password.')
        # Pin both logical host and network address, regardless of ambient libpq settings.
        self.uri = (f'postgresql://fastpath_smoke:{quote(password, safe="")}@127.0.0.1:55432/fastpath_smoke'
                    '?hostaddr=127.0.0.1&connect_timeout=5')
        with closing(psycopg2.connect(self.uri)) as conn, conn.cursor() as cur:
            cur.execute("""
                SELECT current_database(), current_user,
                       EXISTS (SELECT FROM pg_catalog.pg_class WHERE relnamespace = 'public'::regnamespace)
            """)
            self.assertEqual(cur.fetchone(), ('fastpath_smoke', 'fastpath_smoke', False),
                             'The smoke test requires a fresh fastpath_smoke database with an empty public schema.')

        app = create_app({
            'DATABASE_URL': self.uri, 'DATABASE_NAME': 'fastpath_smoke', 'DATABASE_SCHEMA': 'public',
            'DATABASE_RAISE_ON_ERROR': True, 'AUTH_REQUIRED': True, 'ALLOW_READONLY': False,
            'DEBUG': False, 'SECRET_KEY': secrets.token_hex(32), 'CUSTOMER_VIEWS': True,
            'PLUGINS': [], 'AUDIT_URL': None,
        })
        self.client = app.test_client()
        with app.test_request_context('/'):
            admin = ApiKey(user='smoke-admin', scopes=[Scope.admin]).create()
        self.admin_headers = {'Authorization': f'Key {admin.key}'}

    def issue_key(self, customer):
        response = self.client.post('/key', headers=self.admin_headers, json={
            'user': f'{customer}-writer', 'customer': customer,
            'scopes': ['read:alerts', 'write:alerts', 'read:oembed', 'read:heartbeats', 'write:heartbeats',
                       'read:blackouts', 'write:blackouts'],
        })
        self.assertEqual(response.status_code, 201)
        return response.get_json()['key']

    def post_alert(self, headers, resource, **fields):
        response = self.client.post('/alert', headers=headers, json={
            'resource': resource, 'environment': 'Production', 'event': 'HighLoad',
            'severity': 'major', 'service': ['Compute'], **fields,
        })
        self.assertEqual(response.status_code, 201)
        return response.get_json()['alert']

    def test_duplicate_search_tenant_scope_and_revocation(self):
        import psycopg2

        self.assertEqual(self.client.get('/alerts').status_code, 401)
        west_key = self.issue_key('west')
        west = {'Authorization': f'Key {west_key}'}
        east = {'Authorization': f'Key {self.issue_key("east")}'}
        target = self.post_alert(west, 'node-alpha')
        self.assertEqual(target['duplicateCount'], 0)
        repeated = self.post_alert(west, 'node-alpha')
        self.assertEqual((repeated['id'], repeated['duplicateCount']), (target['id'], 1))
        decoy = self.post_alert(west, 'node-bravo')
        foreign = self.post_alert(east, 'node-alpha')

        with closing(psycopg2.connect(self.uri)) as conn, conn.cursor() as cur:
            cur.execute('SELECT id, customer, duplicate_count FROM public.alerts')
            self.assertCountEqual(cur.fetchall(), [
                (target['id'], 'west', 1), (decoy['id'], 'west', 0), (foreign['id'], 'east', 0),
            ])

        # Both west alerts match the first two operands. Only the target matches the third.
        query = {'q': 'environment:Production AND event:HighLoad AND resource:node-alpha'}
        for headers, expected in [(west, target), (east, foreign)]:
            with self.subTest(customer=expected['customer']):
                response = self.client.get('/alerts', headers=headers, query_string=query)
                self.assertEqual(response.status_code, 200)
                body = response.get_json()
                self.assertEqual(body['total'], 1)
                self.assertEqual(body['severityCounts'], {expected['severity']: 1})
                self.assertEqual(body['statusCounts'], {expected['status']: 1})
                self.assertEqual([row['id'] for row in body['alerts']], [expected['id']])
        self.assertEqual(self.client.get(f'/alert/{foreign["id"]}', headers=west).status_code, 404)
        self.assertNotEqual(repeated['lastReceiveId'], target['id'])
        for value in (target['id'], target['id'].upper(), target['id'][:-1], repeated['lastReceiveId']):
            with self.subTest(lookup=value):
                response = self.client.get(f'/alert/{value}', headers=west)
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.get_json()['alert']['id'], target['id'])
                self.assertEqual(self.client.get(f'/alert/{value}', headers=east).status_code, 404)

        self.check_operator_queue(west, east, target, decoy, repeated)
        self.check_counts_and_bulk(west, east, target, decoy, foreign)
        self.check_alert_notes(west, east, target, foreign)
        for kind, payload in [('heartbeat', {'origin': 'scope-probe'}), ('blackout', {'environment': 'Test'})]:
            self.check_customer_records(kind, payload, west, east)
        self.check_environment_and_service_counts(west, east)
        self.check_atomic_key_usage()
        self.check_bulk_id_work(west, east, target, decoy, foreign)

        self.assertEqual(self.client.delete(f'/key/{west_key}', headers=self.admin_headers).status_code, 200)
        self.assertEqual(self.client.get('/alerts', headers=west, query_string=query).status_code, 401)

    def check_operator_queue(self, west, east, target, decoy, repeated):
        import psycopg2

        with closing(psycopg2.connect(self.uri)) as conn, conn.cursor() as cur:
            cur.execute("UPDATE public.alerts SET last_receive_time='2026-01-01 00:00:00.123001' WHERE customer='west'")
            conn.commit()

        def get(route='/alerts/queue', headers=west, **params):
            response = self.client.get(route, headers=headers, query_string=params)
            self.assertEqual(response.status_code, 200)
            return response.get_json()

        first = get(**{'page-size': 1})
        second = get(cursor=first['nextCursor'], **{'page-size': 1})
        ids = [page['alerts'][0]['id'] for page in (first, second)]
        self.assertEqual(ids, sorted([target['id'], decoy['id']], reverse=True))
        self.assertEqual(first['asOf'], second['asOf'])
        self.assertIsNone(second['nextCursor'])
        self.assertNotIn('total', first)
        self.assertEqual(set(first['alerts'][0]), {
            'id', 'resource', 'event', 'severity', 'status', 'service', 'environment', 'customer',
            'lastReceiveTime', 'updateTime', 'duplicateCount',
        })
        count = get('/alerts/queue/count', **{'as-of': first['asOf']})
        self.assertEqual(count['total'], 2)
        self.assertEqual(self.client.get('/alerts/queue', query_string={'cursor': first['nextCursor']},
                                         headers=east).status_code, 400)
        for params in [{'resource': 'node-alpha', 'service': 'Compute'},
                       {'q': 'event:HighLoad AND resource:node-alpha'},
                       {'receipt-id': repeated['lastReceiveId']}, {'id-prefix': repeated['lastReceiveId'][:12].upper()},
                       {'resource': 'node-alpha', 'service-contains': 'OMP'}]:
            with self.subTest(queue=params):
                self.assertEqual([a['id'] for a in get(**params)['alerts']], [target['id']])
        self.assertEqual(get(headers=east, **{'receipt-id': repeated['lastReceiveId']})['alerts'], [])
        self.assertEqual(get(**{'id-prefix': '%'})['alerts'], [])
        self.assertEqual(get(resource='~node')['alerts'], [])
        self.assertEqual(get(**{'service-contains': '%'})['alerts'], [])
        self.assertEqual(get(service='omp')['alerts'], [])
        self.assertEqual(self.client.get('/alerts/queue').status_code, 401)

    def check_environment_and_service_counts(self, west, east):
        west_env = "Lab's west"
        services = [f'service-{n:04d}' for n in range(1001)]
        first = self.post_alert(west, 'list-one', environment=west_env, service=services)
        second = self.post_alert(west, 'list-two', environment=west_env, severity='warning', service=[services[0]])
        self.post_alert(east, 'east-only', environment='A-foreign', service=['private-east'])

        def listing(route, **params):
            response = self.client.get('/' + route, headers=west, query_string=params)
            self.assertEqual(response.status_code, 200)
            return response.get_json()

        expected = {'environment': west_env, 'count': 2, 'severityCounts': {'major': 1, 'warning': 1},
                    'statusCounts': {first['status']: 2}}
        self.assertEqual(first['status'], second['status'])
        page = listing('environments', **{'page-size': 1})
        self.assertEqual((page['total'], page['pages'], page['more'], page['environments']), (2, 2, True, [expected]))
        page = listing('environments', **{'page-size': 1, 'page': 2, 'environment': west_env})
        self.assertEqual(page['environments'], [
            {'environment': 'Production', 'count': 0, 'severityCounts': {}, 'statusCounts': {}},
        ])

        result = listing('services')
        self.assertEqual(result['total'], 1000)
        self.assertEqual(result['services'][0], {**expected, 'service': services[0]})
        self.assertEqual([(row['environment'], row['service']) for row in result['services']],
                         [(west_env, service) for service in services[:1000]])
        self.assertEqual(result['services'][-1], {
            'environment': west_env, 'service': services[999], 'count': 1,
            'severityCounts': {'major': 1}, 'statusCounts': {first['status']: 1},
        })

    def check_counts_and_bulk(self, west, east, target, decoy, foreign):
        self.post_alert(self.admin_headers, 'global-row')
        for headers, total in [(west, 2), (east, 1), (self.admin_headers, 4)]:
            counts = self.client.get('/alerts/count', headers=headers).get_json()
            self.assertEqual((counts['total'], counts['severityCounts'], counts['statusCounts']),
                             (total, {'major': total}, {target['status']: total}))
            embed = self.client.get('/oembed', query_string={
                'url': '/alerts/count?severity=major&severity=minor', 'title': 'Fixture',
            }, headers=headers)
            self.assertEqual(embed.status_code, 200)
            self.assertIn(f'<b>{total}</b>', embed.get_json()['html'])
        for path in ['/alerts', '/alerts/count']:
            empty = self.client.get(path, headers=west, query_string={'resource': 'absent'}).get_json()
            self.assertEqual((empty['total'], empty['severityCounts'], empty['statusCounts']), (0, {}, {}))
        response = self.client.put('/_bulk/alerts/tag', headers=west, json={'tags': ['scoped']})
        self.assertEqual(response.status_code, 200)
        self.assertCountEqual(response.get_json()['updated'], [target['id'], decoy['id']])
        self.assertNotIn('scoped', self.client.get(f'/alert/{foreign["id"]}', headers=east).get_json()['alert']['tags'])

    def check_alert_notes(self, west, east, target, foreign):
        parent = f'/alert/{foreign["id"]}'
        created = self.client.put(f'{parent}/note', headers=east, json={'text': 'original'})
        self.assertEqual(created.status_code, 201)
        note_id = created.get_json()['id']
        wrong_parent = f'/alert/{target["id"]}/note/{note_id}'
        self.assertEqual(self.client.put(wrong_parent, headers=west, json={'text': 'update'}).status_code, 404)
        self.assertEqual(self.client.delete(wrong_parent, headers=west).status_code, 404)
        notes = self.client.get(f'{parent}/notes', headers=east).get_json()['notes']
        self.assertEqual([(n['id'], n['text']) for n in notes], [(note_id, 'original')])
        self.assertEqual(self.client.delete(f'{parent}/note/{note_id}', headers=east).status_code, 200)

    def check_customer_records(self, kind, payload, west, east):
        def create(headers):
            response = self.client.post(f'/{kind}', headers=headers, json=payload)
            self.assertEqual(response.status_code, 201)
            return f'/{kind}/{response.get_json()["id"]}'

        own, other, global_record = [create(headers) for headers in (west, east, self.admin_headers)]
        self.assertEqual(self.client.get(own, headers=west).status_code, 200)
        for path in (other, global_record):
            self.assertEqual(self.client.get(path, headers=west).status_code, 404)
            self.assertEqual(self.client.delete(path, headers=west).status_code, 404)
            self.assertEqual(self.client.get(path, headers=self.admin_headers).status_code, 200)
        self.assertEqual(self.client.delete(own, headers=west).status_code, 200)
        self.assertEqual(self.client.delete(global_record, headers=self.admin_headers).status_code, 200)

    def check_atomic_key_usage(self):
        from concurrent.futures import ThreadPoolExecutor
        from unittest.mock import patch

        import psycopg2

        from alerta.app import key_helper
        from alerta.models.key import ApiKey

        app = self.client.application
        with app.app_context():
            key = ApiKey(user='desk', customer='west', scopes=['read:alerts']).create()
        headers = {'Authorization': 'Key ' + key.key}
        with patch.dict(app.config, FASTPATH_ATOMIC_KEY_USAGE=True), closing(psycopg2.connect(self.uri)) as conn, conn.cursor() as cur:
            def usage():
                cur.execute('SELECT count, last_used_time FROM keys WHERE id=%s', (key.id,))
                return cur.fetchone()

            with app.test_request_context('/'):
                first = ApiKey.verify_key(key.id)
            self.assertEqual((first.id, first.count, first.last_used_time), (key.id, 0, None))
            self.assertIsNotNone(usage()[1])
            self.assertEqual(self.client.put('/_bulk/alerts/status', headers=headers, json={'status': 'ack'}).status_code, 403)
            def get(_):
                return app.test_client().get('/alerts/queue?page-size=1', headers=headers).status_code
            with ThreadPoolExecutor(max_workers=4) as executor:
                self.assertEqual(list(executor.map(get, range(12))), [200] * 12)
            self.assertEqual(usage()[0], 14)
            cur.execute("UPDATE keys SET expire_time='2000-01-01' WHERE id=%s", (key.id,))
            conn.commit()
            self.assertEqual(get(None), 401)
            self.assertEqual(usage()[0], 14)
            cur.execute("UPDATE keys SET expire_time=NULL, count=NULL WHERE id=%s", (key.id,))
            conn.commit()
            with app.test_request_context('/'):
                self.assertIsNotNone(ApiKey.verify_key(key.key))
                with patch.object(key_helper, 'api_key_expire_days', 0):
                    self.assertIsNone(ApiKey.verify_key(key.key))
            self.assertIsNone(usage()[0])
            cur.execute('DELETE FROM keys WHERE id=%s', (key.id,))
            conn.commit()
            self.assertEqual(get(None), 401)

    def check_bulk_id_work(self, west, east, target, decoy, foreign):
        from types import SimpleNamespace
        from unittest.mock import Mock, patch

        from alerta.app import db
        from alerta.views.bulk import _alert_batches
        app = self.client.application
        query = {'environment': 'Production', 'sort-by': 'resource'}
        with patch.dict(app.config, FASTPATH_BULK_ID_BATCHES=True):
            args = dict(headers=west, query_string=query)
            updated = self.client.put('/_bulk/alerts/status', json={'status': 'ack'}, **args)
            self.assertEqual(updated.status_code, 200)
            self.assertCountEqual(updated.get_json()['updated'], [target['id'], decoy['id']])
            self.assertEqual(self.client.get('/alert/' + foreign['id'], headers=east).get_json()['alert']['status'], foreign['status'])
            missing = self.client.put('/_bulk/alerts/status', headers=west, query_string={'resource': 'missing'}, json={'status': 'ack'})
            self.assertEqual(missing.status_code, 404)
            delay = Mock(return_value=SimpleNamespace(id='sample-task'))
            tasks = SimpleNamespace(action_alerts=SimpleNamespace(delay=delay))
            with patch.dict('sys.modules', {'alerta.tasks': tasks}), patch.object(db, 'get_bulk_alert_batch', side_effect=AssertionError):
                queued = self.client.put('/_bulk/alerts/action', json={'action': 'ack'}, **args)
            self.assertEqual(queued.status_code, 202)
            self.assertEqual(delay.call_args.args[0], updated.get_json()['updated'])
            self.assertEqual(delay.call_args.args[-1], ['west'])
            with app.app_context():
                rows = list(_alert_batches([foreign['id'], decoy['id']], ['west']))
                self.assertEqual([row.id for row in rows], [decoy['id']])
