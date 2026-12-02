import unittest

from werkzeug.datastructures import MultiDict

from alerta.database.backends.postgres.utils import Alerts, Blackouts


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
