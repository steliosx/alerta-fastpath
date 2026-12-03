"""PostgreSQL operator queue with a narrow response and seek pagination."""

from datetime import datetime, timezone
from functools import partial
from hashlib import sha256
import json

from flask import current_app, g, jsonify, request
from flask_cors import cross_origin
from itsdangerous import BadData, URLSafeTimedSerializer
from werkzeug.datastructures import MultiDict

from alerta.app import db, qb
from alerta.auth.decorators import permission
from alerta.database.backends.postgres.utils import Alerts as PostgresAlerts
from alerta.exceptions import ApiError
from alerta.models.enums import Scope
from alerta.utils.format import DateTime

from . import api

EXACT_FIELDS = ('resource', 'event', 'environment', 'severity', 'status', 'service')
LOOKUP_FIELDS = ('receipt-id', 'id-prefix', 'service-contains')
SERVICE_SUBSTRING_SQL = ("EXISTS (SELECT 1 FROM unnest(service) AS member(label) "
                         "WHERE member.label ILIKE %(_queue_service_pattern)s ESCAPE '!')")
SEARCH_FIELDS = {'q', 'q.df'}
AUTH_PARAMS = {'api-key', 'token'}
CURSOR_MAX_AGE = 8 * 3600


def _timestamp(dt):
    # Keep database microseconds for seek pagination, even for legacy/imported rows.
    return dt.isoformat(timespec='microseconds') + 'Z'


def _cutoff(value=None):
    if value is None:
        return _timestamp(datetime.now(timezone.utc).replace(tzinfo=None))
    try:
        return _timestamp(DateTime.parse(value))
    except (TypeError, ValueError, AttributeError):
        raise ApiError('Invalid queue cutoff.', 400) from None


def _one(params, name, default=None):
    values = params.getlist(name)
    if len(values) > 1:
        raise ApiError(f'Duplicate queue parameter: {name}', 400)
    return values[0] if values else default


def _filters(params, controls):
    unknown = set(params) - set(EXACT_FIELDS + LOOKUP_FIELDS) - SEARCH_FIELDS - AUTH_PARAMS - controls
    if unknown:
        raise ApiError('Unsupported queue filter.', 400)
    search = MultiDict()
    for field in sorted(SEARCH_FIELDS):
        if field in params:
            search.add(field, _one(params, field))
    pickers = {field: sorted(set(params.getlist(field))) for field in EXACT_FIELDS if field in params}
    for field in LOOKUP_FIELDS:
        if field in params:
            pickers[field] = [_one(params, field)]
    for values in pickers.values():
        if any(not value or '\x00' in value for value in values):
            raise ApiError('Invalid exact filter value.', 400)
    return search, pickers


def _literal_like(value):
    return value.replace('!', '!!').replace('%', '!%').replace('_', '!_')


def _filtered_query(search, pickers, cutoff, *, ordered_page=False):
    query = qb.alerts.from_params(search, customers=g.customers)
    parts = [f'({query.where})', 'last_receive_time <= %(_queue_cutoff)s::timestamp']
    bindings = dict(query.vars, _queue_cutoff=cutoff)
    customers = g.customers
    if (ordered_page and not search and not pickers and qb.alerts.from_params is PostgresAlerts.from_params
            and isinstance(customers, list) and len(customers) == 1 and isinstance(customers[0], str)
            and query.vars == {'customers': customers} and query.where == '1=1\nAND customer=ANY(%(customers)s)'):
        parts.append('customer=%(_queue_single_customer)s')
        bindings['_queue_single_customer'] = customers[0]
    for field, values in pickers.items():
        if field == 'receipt-id':
            parts.append('last_receive_id = %(_queue_receipt)s')
            bindings['_queue_receipt'] = values[0]
            continue
        if field == 'id-prefix':
            # LIKE escape character "!" makes punctuation in a pasted ID literal.
            prefix = _literal_like(values[0]) + '%'
            parts.append("(lower(id) LIKE lower(%(_queue_prefix)s) ESCAPE '!' "
                         "OR lower(last_receive_id) LIKE lower(%(_queue_prefix)s) ESCAPE '!')")
            bindings['_queue_prefix'] = prefix
            continue
        if field == 'service-contains':
            parts.append(SERVICE_SUBSTRING_SQL)
            bindings['_queue_service_pattern'] = '%' + _literal_like(values[0]) + '%'
            continue
        # All SQL field names originate in EXACT_FIELDS.
        key = f'_queue_{field}'
        if field == 'service':
            parts.append(f'service && %({key})s::text[]')
        elif len(values) == 1:
            parts.append(f'{field} = %({key})s')
            bindings[key] = values[0]
            continue
        else:
            parts.append(f'{field} = ANY(%({key})s::text[])')
        bindings[key] = values
    return query._replace(where=' AND '.join(parts), vars=bindings)


def _read_page(params):
    search, pickers = _filters(params, {'cursor', 'page-size', 'as-of'})
    try:
        limit = int(_one(params, 'page-size', 25))
    except (TypeError, ValueError):
        raise ApiError('Invalid queue page size.', 400) from None
    if not 1 <= limit <= 100:
        raise ApiError('Queue page size must be between 1 and 100.', 400)

    identity = [g.login, sorted(g.customers or []), sorted(search.items()), pickers]
    fingerprint = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    signer = URLSafeTimedSerializer(current_app.secret_key, salt='fastpath-queue-v1')
    after = None
    cutoff_param = _one(params, 'as-of')
    token = _one(params, 'cursor')
    if token is not None:
        try:
            scope, cutoff, after_time, after_id = signer.loads(token, max_age=CURSOR_MAX_AGE)
        except (BadData, TypeError, ValueError):
            raise ApiError('Invalid or expired queue cursor.', 400) from None
        if scope != fingerprint or (cutoff_param is not None and _cutoff(cutoff_param) != cutoff):
            raise ApiError('Queue cursor belongs to a different search.', 400)
        after = (after_time, after_id)
    else:
        cutoff = _cutoff(cutoff_param)

    query = _filtered_query(search, pickers, cutoff, ordered_page=True)
    rows = db.get_operator_queue(query, limit=limit + 1, after=after)
    more = len(rows) > limit
    visible = rows[:limit]
    issue_cursor = None
    if more:
        last = visible[-1]
        issue_cursor = partial(signer.dumps, (fingerprint, cutoff, _timestamp(last.lastReceiveTime), last.id))
    alerts = []
    for row in visible:
        item = row._asdict()
        item['lastReceiveTime'] = _timestamp(row.lastReceiveTime)
        item['updateTime'] = _timestamp(row.updateTime) if row.updateTime is not None else None
        alerts.append(item)
    return dict(status='ok', alerts=alerts, more=more, nextCursor=None, asOf=cutoff), issue_cursor


def queue_page(params):
    """Current principal's queue page. The caller must enforce read:alerts."""
    page, issue_cursor = _read_page(params)
    if issue_cursor is not None:
        page['nextCursor'] = issue_cursor()
    return page


_BUILTIN_QUEUE_PAGE = queue_page


def window_page(params):
    # A site can supply its own fully rendered page and continuation.
    if queue_page is not _BUILTIN_QUEUE_PAGE:
        return queue_page(params), None
    return _read_page(params)


@api.route('/alerts/queue', methods=['GET'])
@cross_origin()
@permission(Scope.read_alerts)
def operator_queue():
    return jsonify(queue_page(request.args))


@api.route('/alerts/queue/count', methods=['GET'])
@cross_origin()
@permission(Scope.read_alerts)
def operator_queue_count():
    search, pickers = _filters(request.args, {'as-of'})
    cutoff = _cutoff(_one(request.args, 'as-of'))
    query = _filtered_query(search, pickers, cutoff)
    severity, status = db.get_severity_status_counts(query)
    return jsonify(status='ok', total=sum(severity.values()), severityCounts=severity,
                   statusCounts=status, asOf=cutoff)
