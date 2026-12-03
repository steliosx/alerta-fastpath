from datetime import datetime, timezone
from unittest import TestCase

from werkzeug.datastructures import MultiDict

from alerta.database.backends.postgres.utils import Alerts
from alerta.exceptions import ApiError


class StrictAlertDatesTest(TestCase):
    def test_existing_absent_and_valid_forms_compile_to_the_same_query(self):
        clock = datetime(2025, 3, 4, 1, 2, 3, 456789)
        for values in ([], [('from-date','2025-02-28T00:01:02.1Z')],
                       [('to-date','2025-2-9t3:4:7.123z')],
                       [('from-date','0001-01-01T00:00:00.000001Z'), ('to-date','2025-03-04T01:02:03.456789Z')]):
            query = MultiDict(values)
            old = Alerts.from_params(query, ['east'], clock)
            self.assertEqual(Alerts.from_params(query, ['east'], clock, strict_date_filters=True), old)
        self.assertEqual(Alerts.from_params(MultiDict(),['east'],clock,strict_date_filters=True).vars['to_date'],
                         clock.replace(tzinfo=timezone.utc))

    def test_each_malformed_empty_or_repeated_explicit_bound_is_rejected(self):
        for name in ('from-date','to-date'):
            for vals in ([''], [' '], ['2025-01-01T00:00:00Z'], ['2025-02-30T00:00:00.0Z'],
                         ['2025-01-01T00:00:00.0000000Z'], ['2025-01-01T00:00:00.0Z'] * 2,
                         ['bad','2025-01-01T00:00:00.0Z']):
                params = MultiDict((name,value) for value in vals)
                with self.assertRaises(ApiError) as err:
                    Alerts.from_params(params,['east'],datetime(2026,1,1),strict_date_filters=True)
                self.assertEqual(err.exception.code, 400)
                self.assertIn(name,str(err.exception))
                Alerts.from_params(params,['east'],datetime(2026,1,1))
