import unittest
from types import SimpleNamespace
from unittest.mock import patch

from pyparsing import ParseException

from werkzeug.datastructures import MultiDict

from alerta.database.backends.postgres.base import Backend
from alerta.database.backends.postgres.queryparser import QueryParser
from alerta.database.backends.postgres.utils import Alerts, Blackouts, Heartbeats, Users
from alerta.exceptions import ApiError


class PostgresSearchTest(unittest.TestCase):
    def test_all_and_operands_and_customer_scope(self):
        params = MultiDict({'q': "environment:Prod AND tags:edge && status:open AND text:O'Brien"})
        query = Alerts.from_params(params, customers=['west'])
        self.assertEqual(
            query.where,
            '("environment" ILIKE %(_qp_0)s AND %(_qp_1)s=ANY("tags") AND '
            '"status" ILIKE %(_qp_2)s AND "text" ILIKE %(_qp_3)s)\nAND customer=ANY(%(customers)s)',
        )
        self.assertEqual(query.vars, {
            '_qp_0': '%Prod%', '_qp_1': 'edge', '_qp_2': '%open%', '_qp_3': "%O'Brien%", 'customers': ['west'],
        })

    def test_explicit_symbolic_and_implicit_or(self):
        params = MultiDict({'q': 'edge OR core || transit access', 'q.df': 'resource'})
        query = Blackouts.from_params(params)
        self.assertEqual(
            query.where,
            '("resource" ILIKE %(_qp_0)s OR "resource" ILIKE %(_qp_1)s OR '
            '"resource" ILIKE %(_qp_2)s OR "resource" ILIKE %(_qp_3)s)',
        )
        self.assertEqual(query.vars, {
            '_qp_0': '%edge%', '_qp_1': '%core%', '_qp_2': '%transit%', '_qp_3': '%access%',
        })

    def test_and_precedence_and_parenthesized_or(self):
        params = MultiDict({'q': 'a OR b AND (c OR d OR e) AND f OR g'})
        query = Alerts.from_params(params)
        self.assertEqual(
            query.where,
            '("text" ILIKE %(_qp_0)s OR ("text" ILIKE %(_qp_1)s AND '
            '("text" ILIKE %(_qp_2)s OR "text" ILIKE %(_qp_3)s OR "text" ILIKE %(_qp_4)s) AND '
            '"text" ILIKE %(_qp_5)s) OR "text" ILIKE %(_qp_6)s)',
        )
        self.assertEqual(query.vars, {f'_qp_{i}': f'%{term}%' for i, term in enumerate('abcdefg')})

    def test_exclusion_after_or_uses_the_whole_preceding_group(self):
        params = MultiDict({'q': 'edge OR core NOT down OR pending'})
        query = Alerts.from_params(params)
        self.assertEqual(
            query.where,
            '((("text" ILIKE %(_qp_0)s OR "text" ILIKE %(_qp_1)s) AND '
            'NOT ("text" ILIKE %(_qp_2)s)) OR "text" ILIKE %(_qp_3)s)',
        )
        self.assertEqual(query.vars, {
            '_qp_0': '%edge%', '_qp_1': '%core%', '_qp_2': '%down%', '_qp_3': '%pending%',
        })

    def test_attribute_filters_and_sorts_keep_json_member_names_in_parameters(self):
        for model in (Alerts, Heartbeats, Users):
            with self.subTest(model=model):
                params = MultiDict([
                    ("attributes.owner's team", 'west'), ('attributes.zone.1', 'blue'),
                    ('sort-by', "-attributes.owner's team"), ('sort-by', 'attributes.zone.1'),
                ])
                query = model.from_params(params)
                self.assertEqual(query.where, '1=1\nAND attributes @> %(_attr_filter_0)s'
                                 '\nAND attributes @> %(_attr_filter_1)s')
                self.assertEqual(query.sort, 'attributes->%(_sort_key_0)s DESC,attributes->%(_sort_key_1)s ASC')
                self.assertEqual(query.vars, {'_attr_filter_0': {"owner's team": 'west'},
                                              '_attr_filter_1': {'zone.1': 'blue'},
                                              '_sort_key_0': "owner's team", '_sort_key_1': 'zone.1'})
                for invalid in ({'attributes.': 'value'}, {'sort-by': 'attributes.'}):
                    with self.assertRaises(ApiError) as error:
                        model.from_params(MultiDict(invalid))
                    self.assertEqual(error.exception.code, 400)

    def test_default_field_is_a_known_column_and_only_replaces_the_default_token(self):
        self.assertEqual(QueryParser().parse('prefix__default_field__:red OR green', default_field='origin')[0],
                         '("prefix__default_field__" ILIKE %(_qp_0)s OR "origin" ILIKE %(_qp_1)s)')
        for field in ("two words", 'field.name', 'x' * 64):
            with self.subTest(field=field), self.assertRaises(ParseException):
                QueryParser().parse('green', default_field=field)
        for model in (Alerts, Blackouts):
            lookup = model.from_params(MultiDict({'q': 'green', 'q.df': 'resource'}))
            self.assertEqual(lookup.where, '"resource" ILIKE %(_qp_0)s')
            with self.assertRaises(ApiError) as error:
                model.from_params(MultiDict({'q': 'green', 'q.df': 'unregistered_field'}))
            self.assertEqual(error.exception.code, 400)

    def test_topn_uses_allowlisted_columns_and_keeps_requested_response_label(self):
        backend = Backend()
        row = SimpleNamespace(count=1, duplicate_count=0, environments=['prod'], services=['api'],
                              resources=[], group_value='Network')
        for method, relation in ((backend.get_topn_count, 'alerts'), (backend.get_topn_flapping, 'topn'),
                                 (backend.get_topn_standing, 'topn')):
            for field, column in (('group', 'group'), ('type', 'event_type'), ('event_type', 'event_type')):
                with self.subTest(method=method.__name__, field=field), patch.object(
                    backend, '_fetchall', return_value=[row]
                ) as fetch:
                    query = Alerts.from_params(MultiDict({'group-by': field}))
                    values = method(query)
                    self.assertIn(f'SELECT {relation}."{column}" AS group_value', fetch.call_args.args[0])
                    self.assertIn(f'GROUP BY {relation}."{column}"', fetch.call_args.args[0])
                    self.assertEqual(values[0][field], 'Network')
            with patch.object(backend, '_fetchall') as fetch:
                with self.assertRaises(ApiError) as error:
                    method(Alerts.from_params(MultiDict({'group-by': 'unregistered_field'})))
                self.assertEqual(error.exception.code, 400)
                fetch.assert_not_called()
