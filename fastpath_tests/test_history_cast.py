import itertools
import random
from unittest import TestCase
from unittest.mock import Mock, patch

from psycopg2.extras import CompositeCaster

from alerta.database.backends.postgres.history_cast import HistoryCaster


def encoded(fields):
    def quote(value):
        if value is None:
            return ''
        if value and not any(x in value for x in ',"\\() \t\n'):
            return value
        return '"' + value.replace('\\', '\\\\').replace('"', '""') + '"'
    return '(' + ','.join(map(quote, fields)) + ')'


class HistoryCasting(TestCase):
    def test_equivalence_for_postgresql_text(self):
        inputs = [None, '', 'NULL', 'open', 'ä🐈', 'a"b', 'a\\b', 'a,b', '(a)', 'any space', 'x\ny']
        caster = HistoryCaster('history_test', 10000, [('a',25),('b',25),('c',25)])
        for fields in itertools.product(inputs, repeat=3):
            record = encoded(fields)
            self.assertEqual(caster.tokenize(record), list(fields))
            self.assertEqual(caster.tokenize(record), CompositeCaster.tokenize(record))

    def test_embedded_quotes_backslashes_and_multibyte_boundaries(self):
        # PostgreSQL quotes the complete value and doubles a literal quote or backslash.
        alphabet = ('a', ',', '"', chr(92), ')', '猫')
        for chars in itertools.product(alphabet, repeat=4):
            fields = [None, ''.join(chars), '', 'ordinary text repeated ' * 16]
            record = encoded(fields)
            self.assertEqual(HistoryCaster.tokenize(record), fields)
            self.assertEqual(HistoryCaster.tokenize(record), CompositeCaster.tokenize(record))

    def test_short_records_delegate_to_the_pinned_driver(self):
        record = '(simple,"2026-12-03 01:00:02",33)'
        with patch.object(CompositeCaster, 'tokenize', wraps=CompositeCaster.tokenize) as stock:
            self.assertEqual(HistoryCaster.tokenize(record), ['simple','2026-12-03 01:00:02','33'])
            stock.assert_called_once_with(record)

    def test_unusual_or_incomplete_text_uses_original_interpretation(self):
        randomizer = random.Random(20261203)
        for n in range(4):
            caster = HistoryCaster('history_test', 10000, [(chr(ord('a')+i),25) for i in range(n)])
            for _ in range(205):
                record='('+'prefix'*48+','+''.join(randomizer.choices('(a,")\\',k=randomizer.randrange(20)))+')'
                self.assertEqual(caster.tokenize(record), CompositeCaster.tokenize(record))

    def test_field_casts_and_record_class_are_still_owned_by_psycopg(self):
        caster = HistoryCaster('history_test', 10000, [('a',25),('b',23),('c',25)])
        cursor = Mock()
        cursor.cast.side_effect = lambda oid, value: (oid,value)
        row=caster.parse('(,"12","")',cursor)
        self.assertIs(type(row), caster.type)
        self.assertEqual(row.a, (25,None))
        self.assertEqual(row.b, (23,'12'))
        self.assertEqual(row.c, (25,''))
        self.assertIsNone(caster.parse(None,cursor))
