"""Opt-in, PostgreSQL-only replay protection for the desk's built-in ACK."""
import hashlib
import json
import re

from flask import Blueprint, current_app, g, jsonify, request
from psycopg2.errors import LockNotAvailable

from alerta.app import alarm_model, db, hooks, plugins
from alerta.auth.decorators import permission
from alerta.database.backends.postgres.base import Backend, CANONICAL_UUID
from alerta.exceptions import ApiError, InvalidAction
from alerta.models.alert import Alert
from alerta.models.alarms.alerta import StateMachine
from alerta.models.enums import Scope, Status
from alerta.utils.audit import write_audit_trail
from alerta.utils.hooks import status_change_hook
from alerta.utils.plugin import Plugins

operator_ack = Blueprint('operator_ack', __name__)

# First component is the intent's UTC epoch, not the expiry of a session/key.
NONCE = re.compile(r'([1-9][0-9]{9})\.([0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12})')
TTL = 86400
MAX_SKEW = 60
PRUNE_GRACE = 86400
MAX_ROW_WAIT_MS = 5000


def digest(parts):
    return hashlib.sha256(json.dumps(parts, separators=(',', ':'), ensure_ascii=True).encode()).digest()


def parse_intent():
    token = request.headers.get('Idempotency-Key', '')
    if NONCE.fullmatch(token):
        raise ApiError('The original experimental ACK format retired. Reconcile the alert history.', 410)
    match = NONCE.fullmatch(token[3:]) if token.startswith('v2.') else None
    if not match:
        raise ApiError('Expected a v2 timestamped UUIDv4 Idempotency-Key.', 400)
    if not request.is_json:
        raise ApiError('Expected a JSON action.', 415)
    raw = request.stream.read(4097)
    if len(raw) > 4096:
        raise ApiError('Action payload is too large.', 413)
    try:
        body = json.loads(raw)
    except (ValueError, UnicodeError, RecursionError):
        raise ApiError('Invalid JSON action.', 400) from None
    if not isinstance(body, dict) or set(body) - {'action', 'text'} or body.get('action') != 'ack':
        raise ApiError('This endpoint accepts only ack with optional text.', 400)
    text = body.get('text', 'ack operator action')
    if not isinstance(text, str) or '\x00' in text or len(text) > 512:
        raise ApiError('Invalid ACK text.', 400)
    try:
        text.encode('utf-8')
    except UnicodeError:
        raise ApiError('Invalid ACK text.', 400) from None
    return token, int(match[1]), text


def ensure_local_hooks(alert):
    app = current_app._get_current_object()
    registry = app.extensions.get('fastpath_plugins')
    if (type(db).__bases__[:1] != (Backend,)
            or type(alarm_model).__bases__[:1] != (StateMachine,)
            or vars(db).keys() & vars(Backend).keys()
            or vars(alarm_model).keys() & {'transition', 'is_suppressed'}
            or type(registry) is not Plugins or registry.plugins or registry.rules
            or getattr(plugins.routing, '__func__', None) is not Plugins.routing
            or getattr(registry._route, '__func__', None) is not Plugins._route
            or app.config['PLUGINS'] or app.config.get('FASTPATH_OUTBOUND_TARGETS')
            or list(status_change_hook.receivers_for(alert)) != [hooks.process_status_change]
            or any(write_audit_trail.receivers_for(app))):
        raise ApiError('Replay-safe ACK requires the built-in PostgreSQL action without external hooks or write-audit receivers.', 409)


class IntentBusy(Exception):
    pass


class AlertBusy(Exception):
    pass


def claim(cur, key, payload, issued):
    # DB time decides both validation and pruning. A retry of a pruned intent
    # stays stale across clock regressions up to the pruning grace.
    cur.execute('SELECT floor(extract(epoch FROM clock_timestamp()))::bigint AS now')
    now = cur.fetchone()[0]
    if not now - TTL < issued <= now + MAX_SKEW:
        raise ApiError('ACK intent expired or client clock ahead. Reconcile the alert history.', 410)
    cur.execute('SELECT payload FROM fastpath_ack_receipts WHERE key = %s', (key,))
    receipt = cur.fetchone()
    if receipt is None:
        cur.execute("""
            DELETE FROM fastpath_ack_receipts WHERE key IN (
                SELECT key FROM fastpath_ack_receipts WHERE expires <= %s
                ORDER BY expires LIMIT 16 FOR UPDATE SKIP LOCKED)
        """, (now - PRUNE_GRACE,))
        cur.execute("""
            INSERT INTO fastpath_ack_receipts (key, payload, expires) VALUES (%s, %s, %s)
            ON CONFLICT (key) DO NOTHING
        """, (key, payload, issued + TTL))
        cur.execute('SELECT payload FROM fastpath_ack_receipts WHERE key = %s', (key,))
        receipt = cur.fetchone()
    if receipt is None or bytes(receipt[0]) != payload:
        raise ApiError('ACK intent does not match its original payload.', 409, errors=['ack_intent_conflict'])


def apply_locked_ack(cur, current, text):
    # The receipt and alert row locks predate this savepoint. Retain them while
    # removing any partial writes from a definitively rejected transition.
    cur.execute('SAVEPOINT operator_transition')
    try:
        if current.status != Status.Open:
            raise InvalidAction('The alert is no longer open.')
        with db.atomic_desk_ack():
            updated = current.from_action('ack', text)
            if not updated or updated.id != current.id:
                raise ApiError('Failed to acknowledge the alert.', 500)
            if updated.status != Status.Ack:
                raise InvalidAction('The alarm model rejected the transition.')
    except InvalidAction:
        cur.execute('ROLLBACK TO SAVEPOINT operator_transition')
        outcome = 'rejected'
    else:
        outcome = 'completed'
    cur.execute('RELEASE SAVEPOINT operator_transition')
    return outcome


@operator_ack.put('/operator/alerts/<alert_id>/ack')
@permission(Scope.write_alerts)
def replay_ack(alert_id):
    if current_app.config.get('FASTPATH_OPERATOR_REPLAY_ACK') is not True:
        raise ApiError('Replay-safe ACK is disabled.', 404)
    if not g.get('login'):
        raise ApiError('An authenticated principal is required.', 403)
    if not CANONICAL_UUID.fullmatch(alert_id):
        raise ApiError('Alert not found.', 404)
    token, issued, text = parse_intent()
    alert = Alert.find_by_id(alert_id, g.customers)
    if alert is None or alert.id != alert_id:
        raise ApiError('Alert not found.', 404)
    ensure_local_hooks(alert)
    principal = ['subject', g.user_id] if g.get('user_id') else ['login', g.login]
    # The original tenant is immutable even when this same authorized principal
    # can see the alert on both sides of an ownership transfer.
    key = digest(['ack-v2', principal, alert_id, token])
    payload = digest([token, 'ack', alert.customer, text])
    conn = db.get_db()
    with conn, conn.cursor() as cur:
        claim(cur, key, payload, issued)
    # Let simultaneous matching callers see the immutable payload immediately,
    # including while the writer is blocked on the alert row. A crashed first
    # caller leaves an uncompleted receipt that a retry can safely take over.
    try:
        with conn, conn.cursor() as cur:
            try:
                cur.execute("""
                    SELECT outcome, expires, floor((expires - extract(epoch FROM clock_timestamp())) * 1000) AS left_ms
                    FROM fastpath_ack_receipts WHERE key = %s FOR UPDATE NOWAIT
                """, (key,))
            except LockNotAvailable:
                raise IntentBusy from None
            receipt = cur.fetchone()
            # A suspended admission can outlive the retention window before
            # this lock. Only an unexpired locked receipt may run the action.
            if receipt is None or receipt[2] <= 0:
                raise ApiError('ACK intent expired. Reconcile the alert history.', 410)
            outcome, expires, left_ms = receipt
            if outcome == 'pending':
                cur.execute("SELECT set_config('lock_timeout', %s, true)", (f'{min(MAX_ROW_WAIT_MS, int(left_ms))}ms',))
                try:
                    cur.execute("""
                        SELECT * FROM alerts WHERE id = %s AND customer IS NOT DISTINCT FROM %s FOR UPDATE
                    """, (alert_id, alert.customer))
                except LockNotAvailable:
                    raise AlertBusy from None
                current = Alert.from_db(cur.fetchone())
                if current is None:
                    raise ApiError('Alert not found.', 404)
                cur.execute('SELECT extract(epoch FROM clock_timestamp()) < %s AS valid', (expires,))
                if not cur.fetchone()[0]:
                    raise ApiError('ACK intent expired. Reconcile the alert history.', 410)
                ensure_local_hooks(current)
                outcome = apply_locked_ack(cur, current, text)
                cur.execute('UPDATE fastpath_ack_receipts SET outcome = %s WHERE key = %s', (outcome, key))
    except IntentBusy:
        return jsonify(status='ok', actionState='in_progress'), 202
    except AlertBusy:
        return jsonify(status='error', actionState='busy'), 503, {'Retry-After': '1'}
    if outcome == 'rejected':
        return jsonify(status='error', actionState='rejected', message='The alert did not accept this ACK.'), 409
    return jsonify(status='ok', actionState='completed')
