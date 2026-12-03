import builtins
from datetime import datetime, timedelta, timezone
import json
import sys
from types import ModuleType
from unittest import TestCase
from unittest.mock import patch

from flask import Flask, jsonify

from alerta.utils.format import AlertaJsonProvider, CustomJSONEncoder, DateTime


class HistoryDatetimeJSONTest(TestCase):
    def test_postgres_datetimes_keep_the_existing_formatter_without_bson_probe(self):
        samples = [datetime(1, 1, 1), datetime(2026, 12, 3, 1, 2, 3, 123999),
                   datetime(2026, 12, 3, 4, 5, 6, 999999, timezone(timedelta(hours=-4)))]
        expected = [DateTime.iso8601(t) for t in samples]
        def tracked(name, *args, **kwargs):
            if name == 'bson':
                raise AssertionError('unexpected optional BSON probe')
            return original(name, *args, **kwargs)
        original = builtins.__import__
        with patch('builtins.__import__', side_effect=tracked):
            self.assertEqual(json.loads(json.dumps(samples, cls=CustomJSONEncoder)), expected)

    def test_datetime_subclasses_and_bson_objects_keep_the_legacy_dispatch_order(self):
        class ForeignDate(datetime):
            pass

        module = ModuleType('bson')
        # Demonstrate the previous priority even for a custom module that
        # recognizes a datetime subclass as a BSON identifier.
        module.ObjectId = ForeignDate
        item = ForeignDate(2024, 1, 1, tzinfo=timezone.utc)
        with patch.dict(sys.modules, bson=module):
            self.assertEqual(CustomJSONEncoder().default(item), str(item))
        with patch.dict(sys.modules, bson=None):
            self.assertEqual(CustomJSONEncoder().default(item), DateTime.iso8601(item))

    def test_flask_provider_and_formatter_overrides_still_see_datetimes(self):
        app = Flask(__name__)
        app.json = AlertaJsonProvider(app)
        instant = datetime(2024, 1, 2)
        with app.app_context(), patch.object(DateTime, 'iso8601', return_value='deployment-time') as formatter:
            self.assertEqual(jsonify({'updateTime': instant}).get_json(), {'updateTime': 'deployment-time'})
            formatter.assert_called_once_with(instant)
