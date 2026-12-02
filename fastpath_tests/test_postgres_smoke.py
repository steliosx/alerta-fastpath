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
            'user': f'{customer}-writer', 'customer': customer, 'scopes': ['read:alerts', 'write:alerts'],
        })
        self.assertEqual(response.status_code, 201)
        return response.get_json()['key']

    def post_alert(self, headers, resource):
        response = self.client.post('/alert', headers=headers, json={
            'resource': resource, 'environment': 'Production', 'event': 'HighLoad',
            'severity': 'major', 'service': ['Compute'],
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
                self.assertEqual([row['id'] for row in body['alerts']], [expected['id']])
        self.assertEqual(self.client.get(f'/alert/{foreign["id"]}', headers=west).status_code, 404)

        self.assertEqual(self.client.delete(f'/key/{west_key}', headers=self.admin_headers).status_code, 200)
        self.assertEqual(self.client.get('/alerts', headers=west, query_string=query).status_code, 401)
