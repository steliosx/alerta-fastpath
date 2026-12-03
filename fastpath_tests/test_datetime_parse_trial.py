"""Check that the parser experiment preserves the legacy result, type and exception message."""
from datetime import datetime
from unittest import TestCase

from alerta.utils.format import DateTime


class Nonstandard(str):
    def __getitem__(self, item):
        raise RuntimeError('Site input subclass should use the legacy path')


def legacy(s):
    if not isinstance(s, str):
        return None
    try:
        return datetime.strptime(s, '%Y-%m-%dT%H:%M:%S.%fZ')
    except Exception:
        raise ValueError('dates must be ISO 8601 date format YYYY-MM-DDThh:mm:ss.sssZ')


def observe(parse, value):
    try:
        result = parse(value)
    except Exception as error:
        return type(error), str(error)
    return type(result), result, result.tzinfo if result else None


class DateTimeTrialTest(TestCase):
    def test_values_types_timezones_and_errors_match(self):
        strings = [
            None, 1, b'2024-01-02T03:04:05.1Z', {}, '', ' ',
            Nonstandard('2024-01-02T03:04:05.1Z'), '2024-1-2T3:4:5.1Z',
            '2024-01-02t03:04:05.1z', '2024-01-02 03:04:05.1Z',
            '٢٠٢٤-01-02T03:04:05.1Z', '2024-01-02T03:04:05.١Z',
            '2024-W01-1T03:04:05.1Z','20240201T030405.123Z',
            '2024-01-02T03:04:05.1234567Z','2024-01-02T03:04:05Z',
            '2024-01-02T03:04:05.0+00:00','2024-01-02T03:04:05.1Z\n',
            '2024-01-02T03:04:05.123Z' + 'X' * 1000,
        ]
        for year in (0, 1, 4, 9, 10, 99, 999, 1000, 1900, 2000, 2023, 2024, 9999):
            for month, day in ((0,1),(1,31),(2,28),(2,29),(2,30),(13,1)):
                for time in ('00:00:00', '23:59:59', '23:59:60', '24:00:00', '13:61:03'):
                    for frac in ('1','91','000','9999','00001','999999'):
                        strings.append(f'{year:04d}-{month:02d}-{day:02d}T{time}.{frac}Z')
        for s in strings:
            self.assertEqual(observe(DateTime.parse, s), observe(legacy, s), repr(s))
