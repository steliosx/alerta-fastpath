"""Optional service-desk view and authenticated first-page reconciliation."""

from hashlib import sha256

from flask import Blueprint, Response, current_app, g, jsonify, render_template, request
from itsdangerous import BadData, URLSafeTimedSerializer

from alerta.auth.decorators import permission
from alerta.exceptions import ApiError
from alerta.models.enums import Scope

operator = Blueprint('operator', __name__)
MAX_CURSOR_BYTES = 8192
WINDOW_SIZE = 10


@operator.get('/operator/')
def console():
    response = current_app.make_response(render_template(
        'operator.html', interval=current_app.config['AUTO_REFRESH_INTERVAL'],
    ))
    response.headers['Content-Security-Policy'] = (
        "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; "
        "base-uri 'none'; frame-ancestors 'none'; form-action 'none'"
    )
    response.headers['Referrer-Policy'] = 'no-referrer'
    return response


def fingerprint(data):
    encoded = current_app.json.dumps(data, sort_keys=True, separators=(',', ':')).encode()
    return sha256(encoded).hexdigest()


@operator.post('/alerts/queue/changes')
@permission(Scope.read_alerts)
def changes():
    from alerta.views.queue import queue_page

    if not request.is_json:
        raise ApiError('A JSON snapshot is required.', 415)
    # Limit streamed as well as known-length input before invoking the decoder.
    if request.content_length is not None and request.content_length > MAX_CURSOR_BYTES + 64:
        raise ApiError('Snapshot is too large.', 413)
    payload = request.stream.read(MAX_CURSOR_BYTES + 65)
    if len(payload) > MAX_CURSOR_BYTES + 64:
        raise ApiError('Snapshot is too large.', 413)
    try:
        incoming = current_app.json.loads(payload)
    except (ValueError, UnicodeError, RecursionError):
        raise ApiError('Invalid snapshot.', 400) from None
    if not isinstance(incoming, dict) or set(incoming) - {'snapshot'}:
        raise ApiError('Invalid snapshot.', 400)
    token = incoming.get('snapshot')
    if token is not None and (not isinstance(token, str) or len(token) > MAX_CURSOR_BYTES):
        raise ApiError('Invalid snapshot.', 400)
    params = request.args.copy()
    if set(params) - {'resource', 'event', 'environment', 'severity', 'status', 'service', 'q'}:
        raise ApiError('Unsupported window filter.', 400)
    params['page-size'] = str(WINDOW_SIZE)
    # Every poll queries today's authorized rows. The signed cursor describes the
    # previous projection only. It is never used to authorize reads or look up IDs.
    page = queue_page(params)
    rows = page['alerts']
    order = [row['id'] for row in rows]
    versions = {row['id']: fingerprint(row) for row in rows}
    scope = fingerprint([g.login, sorted(g.customers or []), sorted(map(str, g.scopes)),
                         sorted(params.lists())])
    signer = URLSafeTimedSerializer(current_app.secret_key, salt='fastpath-operator-window-v1')
    previous = None
    if token:
        try:
            previous_scope, previous_order, previous_versions, previous_more = signer.loads(token, max_age=300)
            if previous_scope == scope:
                previous = previous_versions
                if previous_order == order and previous == versions and previous_more == page['more']:
                    return Response(status=204)
        except BadData:
            pass
    reset = previous is None
    previous = previous or {}
    return jsonify(
        reset=reset, order=order, removed=[key for key in previous if key not in versions],
        upserts=[row for row in rows if previous.get(row['id']) != versions[row['id']]],
        more=page['more'], nextCursor=page['nextCursor'], asOf=page['asOf'],
        snapshot=signer.dumps([scope, order, versions, page['more']]),
    )
