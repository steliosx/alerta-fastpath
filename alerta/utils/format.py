import datetime
import json
import re
import traceback
from decimal import Decimal
from typing import Any, Optional, Union

from flask.json.provider import JSONProvider

dt = datetime.datetime
_UTC_WITH_FRACTION = re.compile(r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{1,6}Z')


class AlertaJsonProvider(JSONProvider):
    """JSON Provider for Flask app to use CustomJSONEncoder."""

    ensure_ascii: bool = True
    sort_keys: bool = True

    def dumps(self, obj, **kwargs):
        kwargs.setdefault('ensure_ascii', self.ensure_ascii)
        kwargs.setdefault('sort_keys', self.sort_keys)
        return json.dumps(obj, **kwargs, cls=CustomJSONEncoder)

    def loads(self, s: Union[str, bytes], **kwargs):
        return json.loads(s, **kwargs)


class CustomJSONEncoder(json.JSONEncoder):
    def default(self, o: Any) -> Any:  # pylint: disable=method-hidden
        # PostgreSQL returns builtin datetime values. In a PostgreSQL-only
        # installation a failed optional BSON import otherwise searches sys.path
        # once for every timestamp in the response.
        if type(o) is datetime.datetime:
            return DateTime.iso8601(o)

        from alerta.models.alert import Alert, History

        # only required if using MongoDB backend
        try:
            from bson import ObjectId
            if isinstance(o, ObjectId):
                return str(o)
        except ModuleNotFoundError:
            pass

        if isinstance(o, datetime.datetime):
            return DateTime.iso8601(o)
        elif isinstance(o, datetime.timedelta):
            return int(o.total_seconds())
        elif isinstance(o, Decimal):
            return str(o)
        elif isinstance(o, (Alert, History)):
            return o.serialize
        elif isinstance(o, Exception):
            return traceback.format_exception_only(o.__class__, o)
        else:
            return json.JSONEncoder.default(self, o)


class DateTime:
    @staticmethod
    def parse(date_str: str) -> Optional[dt]:
        if not isinstance(date_str, str):
            return None
        if type(date_str) is str and _UTC_WITH_FRACTION.fullmatch(date_str):
            # The public API returns a naive UTC datetime. Preserve strptime's
            # behavior for every other spelling and for invalid calendar dates.
            try:
                return datetime.datetime.fromisoformat(date_str[:-1])
            except ValueError:
                pass
        try:
            return datetime.datetime.strptime(date_str, '%Y-%m-%dT%H:%M:%S.%fZ')
        except Exception:
            raise ValueError('dates must be ISO 8601 date format YYYY-MM-DDThh:mm:ss.sssZ')

    @staticmethod
    def iso8601(dt: dt) -> str:
        # PostgreSQL normally returns naive timestamps. isoformat truncates to
        # milliseconds in C. Keep the historical timezone and early-year formatting.
        if type(dt) is datetime.datetime and dt.tzinfo is None and dt.year >= 1000:
            return dt.isoformat(timespec='milliseconds') + 'Z'
        return dt.replace(microsecond=0).strftime('%Y-%m-%dT%H:%M:%S') + f'.{int(dt.microsecond // 1000):03}Z'


def custom_json_dumps(obj: object) -> str:
    return json.dumps(obj, cls=CustomJSONEncoder)


def register_custom_serializer() -> None:
    from kombu.serialization import register  # pylint: disable=import-error
    register('customjson', custom_json_dumps, json.loads,
             content_type='application/x-customjson',
             content_encoding='utf-8')
