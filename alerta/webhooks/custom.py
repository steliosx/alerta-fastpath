from flask import abort, after_this_request, current_app, g, jsonify, request
from flask_cors import cross_origin
from werkzeug.http import parse_list_header

from alerta.app import custom_webhooks
from alerta.auth.decorators import permission
from alerta.exceptions import (AlertaException, ApiError, BlackoutPeriod,
                               ForwardingLoop, HeartbeatReceived, RateLimit,
                               RejectException)
from alerta.models.alert import Alert
from alerta.models.enums import Scope
from alerta.utils.api import assign_customer, process_alert
from alerta.utils.audit import write_audit_trail

from . import webhooks


def _minimal_receipt(prefer):
    # Prefer is a comma-separated list. A quoted comma inside an unrelated
    # preference is data. Conflicting return preferences keep the full response.
    values = set()
    for item in parse_list_header(prefer):
        name, sep, value = item.split(';', 1)[0].partition('=')
        if name.strip().lower() == 'return':
            value = value.strip().lower()
            values.add(value[1:-1] if sep and value.startswith('"') and value.endswith('"') else value)
    return values == {'minimal'}


@webhooks.before_request
def bound_receiver_body():
    if current_app.extensions.get('fastpath_integrations'):
        limit = request.max_content_length
        request.max_content_length = 262144 if limit is None else min(limit, 262144)
        if request.content_length is not None and request.content_length > request.max_content_length:
            abort(413)


@webhooks.route('/webhooks/<webhook>', defaults={'path': ''}, methods=['OPTIONS', 'GET', 'POST'])
@webhooks.route('/webhooks/<webhook>/<path:path>', methods=['OPTIONS', 'GET', 'POST'])
@cross_origin()
@permission(Scope.write_webhooks)
def custom(webhook, path):
    receivers = custom_webhooks.for_request()
    if webhook not in receivers:
        raise ApiError(f"Custom webhook '{webhook}' not found.", 404)

    if current_app.extensions.get('fastpath_integrations'):
        if request.method != 'POST':
            raise ApiError('Receiver requires POST.', 405)
        if not request.is_json:
            raise ApiError('Receiver requires JSON.', 415)
        payload = request.get_json()
        try:
            rv = receivers[webhook].incoming(path, request.args, payload)
        except ValueError as e:
            raise ApiError(str(e), 400) from e
    else:
        rv = _legacy_receive(receivers[webhook], path)

    if isinstance(rv, Alert):
        rv = [rv]

    if isinstance(rv, list):
        alerts = []
        if current_app.extensions.get('fastpath_integrations') and len(rv) > 1:
            @after_this_request
            def record_batch_progress(response):
                # Only completed items form a retry-safe prefix. A failing item
                # may already have committed before a later hook raised.
                response.headers['X-Fastpath-Completed-Items'] = str(len(alerts))
                return response

        for alert in rv:
            alert.customer = assign_customer(wanted=alert.customer)

            def audit_trail_alert(event: str):
                write_audit_trail.send(current_app._get_current_object(), event=event, message=alert.text, user=g.login,  # type: ignore
                                       customers=g.customers, scopes=g.scopes, resource_id=alert.id, type='alert',
                                       request=request)

            try:
                alert = process_alert(alert)
            except RejectException as e:
                audit_trail_alert(event='alert-rejected')
                raise ApiError(str(e), 403)
            except RateLimit as e:
                audit_trail_alert(event='alert-rate-limited')
                return jsonify(status='error', message=str(e), id=alert.id), 429
            except HeartbeatReceived as heartbeat:
                audit_trail_alert(event='alert-heartbeat')
                return jsonify(status='ok', message=str(heartbeat), id=heartbeat.id), 202
            except BlackoutPeriod as e:
                audit_trail_alert(event='alert-blackout')
                return jsonify(status='ok', message=str(e), id=alert.id), 202
            except ForwardingLoop as e:
                return jsonify(status='ok', message=str(e)), 202
            except AlertaException as e:
                raise ApiError(e.message, code=e.code, errors=e.errors)
            except Exception as e:
                raise ApiError(str(e), 500)

            text = f'alert received via {webhook} webhook'
            write_audit_trail.send(current_app._get_current_object(), event='webhook-received', message=text,
                                   user=g.login, customers=g.customers, scopes=g.scopes, resource_id=alert.id,
                                   type='alert', request=request)
            alerts.append(alert)

        if len(alerts) == 1:
            alert = alerts[0]
            if current_app.extensions.get('fastpath_integrations'):
                if _minimal_receipt(request.headers.get('Prefer', '')):
                    response = jsonify(status='ok', id=alert.id)
                    response.headers['Preference-Applied'] = 'return=minimal'
                else:
                    response = jsonify(status='ok', id=alert.id, alert=alert.serialize)
                response.vary.add('Prefer')
                return response, 201
            return jsonify(status='ok', id=alert.id, alert=alert.serialize), 201
        return jsonify(status='ok', ids=[alert.id for alert in alerts]), 201

    else:
        text = f'request received via {webhook} webhook'
        write_audit_trail.send(current_app._get_current_object(), event='webhook-received', message=text,
                               user=g.login, customers=g.customers, scopes=g.scopes, resource_id=None,
                               type='user-defined', request=request)
        return rv


def _legacy_receive(receiver, path):
    try:
        return receiver.incoming(
            path=path or request.path,
            query_string=request.args,
            payload=request.get_json(silent=True) or request.form or request.get_data(as_text=True)
        )
    except TypeError:
        return receiver.incoming(
            query_string=request.args,
            payload=request.get_json(silent=True) or request.form or request.get_data(as_text=True)
        )
    except AlertaException as e:
        raise ApiError(e.message, code=e.code, errors=e.errors)
    except Exception as e:
        raise ApiError(str(e), 400)
