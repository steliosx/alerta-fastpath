"""Lab route: one bounded step of housekeeping, with the functions of the real route.

This file is not part of the product. bench/housekeeping_trial.py copies it into the lab
folder and registers its blueprint on the application that Gunicorn serves. The real route
GET /management/housekeeping does two DELETE statements without a limit, reads three
complete lists, and then changes each alert. This route does one phase for at most 'limit'
alerts in one request, so the caller decides the size of each step.

Phases, in the order of the real route:
  delete_old    closed or expired alerts older than DELETE_EXPIRED_AFTER
  delete_info   informational alerts older than DELETE_INFO_AFTER
  expire        alerts whose timeout passed
  unshelve      shelved alerts whose shelve timeout passed
  unack         acknowledged alerts whose ACK timeout passed

The WHERE conditions are the text of get_expired(), get_unshelve() and get_unack() in
alerta/database/backends/postgres/base.py. The additions are a limit, an order by id, and
'id > after' so that an alert that a plugin rejects is not read again in the same pass.

Known differences from the real route:
  - The due alerts are read again for each step. The real route reads all three lists
    before the first change, so it can send 'timeout' to an alert that it expired a moment
    before. This route does not.
  - A rejected alert is reported in 'rejected' with HTTP 200. The real route answers 500
    at the end of the pass.
  - The thresholds come from the configuration only. The real route also takes hours in
    the query string.
"""

from flask import Blueprint, current_app, g, jsonify, request

from alerta.app import alarm_model, db
from alerta.auth.decorators import permission
from alerta.exceptions import ApiError, RejectException
from alerta.models.alert import Alert
from alerta.models.enums import Scope
from alerta.utils.api import process_action
from alerta.utils.audit import write_audit_trail

lab = Blueprint('lab_housekeeping', __name__)

MAX_LIMIT = 1000

DELETES = {
    'delete_old': """
        DELETE FROM alerts WHERE id IN (
            SELECT id FROM alerts
             WHERE status IN ('closed', 'expired')
               AND last_receive_time < (NOW() at time zone 'utc' - INTERVAL '1 second' * %(threshold)s)
             ORDER BY id LIMIT %(limit)s FOR UPDATE SKIP LOCKED)
    """,
    'delete_info': """
        DELETE FROM alerts WHERE id IN (
            SELECT id FROM alerts
             WHERE severity=%(inform_severity)s
               AND last_receive_time < (NOW() at time zone 'utc' - INTERVAL '1 second' * %(threshold)s)
             ORDER BY id LIMIT %(limit)s FOR UPDATE SKIP LOCKED)
    """,
}

SELECTS = {
    'expire': """
        SELECT *
          FROM alerts
         WHERE status NOT IN ('expired') AND COALESCE(timeout, %(default_timeout)s)!=0
           AND (last_receive_time + INTERVAL '1 second' * timeout) < NOW() at time zone 'utc'
           AND id > %(after)s
      ORDER BY id LIMIT %(limit)s
    """,
    'unshelve': """
        SELECT DISTINCT ON (a.id) a.*
          FROM alerts a, UNNEST(history) h
         WHERE a.status='shelved'
           AND h.type='shelve'
           AND h.status='shelved'
           AND COALESCE(h.timeout, %(default_timeout)s)!=0
           AND (a.update_time + INTERVAL '1 second' * h.timeout) < NOW() at time zone 'utc'
           AND a.id > %(after)s
      ORDER BY a.id, a.update_time DESC LIMIT %(limit)s
    """,
    'unack': """
        SELECT DISTINCT ON (a.id) a.*
          FROM alerts a, UNNEST(history) h
         WHERE a.status='ack'
           AND h.type='ack'
           AND h.status='ack'
           AND COALESCE(h.timeout, %(default_timeout)s)!=0
           AND (a.update_time + INTERVAL '1 second' * h.timeout) < NOW() at time zone 'utc'
           AND a.id > %(after)s
      ORDER BY a.id, a.update_time DESC LIMIT %(limit)s
    """,
}

DEFAULT_TIMEOUT = {'expire': 'ALERT_TIMEOUT', 'unshelve': 'SHELVE_TIMEOUT', 'unack': 'ACK_TIMEOUT'}


def _audit(event, message, alert):
    write_audit_trail.send(current_app._get_current_object(), event=event, message=message, user=g.login,
                           customers=g.customers, scopes=g.scopes, resource_id=alert.id, type='alert',
                           request=request)


def _delete(phase, limit):
    config = current_app.config
    threshold = config['DELETE_EXPIRED_AFTER'] if phase == 'delete_old' else config['DELETE_INFO_AFTER']
    if not threshold:
        return 0
    connection = db.get_db()
    with connection.cursor() as cursor:
        cursor.execute(DELETES[phase], {'threshold': threshold, 'limit': limit,
                                        'inform_severity': alarm_model.DEFAULT_INFORM_SEVERITY})
        deleted = cursor.rowcount
    connection.commit()
    return deleted


def _change(phase, limit, after):
    """The body of the two loops of the real route, for one step of one list."""
    rows = db._fetchall(SELECTS[phase], {'default_timeout': current_app.config[DEFAULT_TIMEOUT[phase]],
                                         'after': after, 'limit': limit})
    alerts = [Alert.from_db(row) for row in rows]
    action = 'expired' if phase == 'expire' else 'timeout'
    name = 'expire' if phase == 'expire' else 'timeout'
    rejected = []
    for alert in alerts:
        try:
            alert, _, text, timeout = process_action(alert, action=action, text='', timeout=None)
            alert = alert.from_expired(text, timeout) if phase == 'expire' else alert.from_timeout(text, timeout)
            alert, _, text, timeout = process_action(alert, action=action, text=text, timeout=timeout,
                                                     post_action=True)
        except RejectException as e:
            _audit(f'alert-{name}-rejected', alert.text, alert)
            rejected.append(str(e))
            continue
        except Exception as e:
            raise ApiError(str(e), 500)
        _audit('alert-expired' if phase == 'expire' else 'alert-timeout', text, alert)
    ids = [row.id for row in rows]
    return ids, rejected


@lab.route('/lab_housekeeping', methods=['GET'])
@permission(Scope.admin_management)
def lab_housekeeping():
    phase = request.args.get('phase', '')
    limit = request.args.get('limit', type=int)
    after = request.args.get('after', '')
    if phase not in DELETES and phase not in SELECTS:
        raise ApiError('unknown phase', 400)
    if not limit or not 0 < limit <= MAX_LIMIT:
        raise ApiError(f'limit must be 1 to {MAX_LIMIT}', 400)
    if phase in DELETES:
        return jsonify(status='ok', phase=phase, deleted=_delete(phase, limit))
    ids, rejected = _change(phase, limit, after)
    return jsonify(status='ok', phase=phase, ids=ids, rejected=rejected)
