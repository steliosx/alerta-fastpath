from functools import wraps
import re
from urllib.parse import urljoin

from flask import current_app, has_request_context, request


_ALERT_LINK = re.compile(r'/alert/([a-zA-Z0-9_-]+)\Z')


def jsonp(func):
    """Wraps JSONified output for JSONP requests."""
    @wraps(func)
    def decorated(*args, **kwargs):
        callback = request.args.get('callback', False)
        if callback:
            data = str(func(*args, **kwargs).data)
            content = str(callback) + '(' + data + ')'
            mimetype = 'application/javascript'
            return current_app.response_class(content, mimetype=mimetype)
        else:
            return func(*args, **kwargs)
    return decorated


def absolute_url(path: str = '') -> str:
    try:
        base_url = current_app.config['BASE_URL'] or request.url_root
    except Exception:
        base_url = '/'
    if not path:
        return base_url
    match = _ALERT_LINK.fullmatch(path)
    if match and has_request_context():
        # A history response can contain 1,000 links under this same mount.
        # Retain just its resolved prefix for the lifetime of this request.
        environ = request.environ
        cached = environ.get('alerta.alert_link_prefix')
        if cached is None or cached[0] != base_url:
            cached = (base_url, urljoin(base_url + '/', 'alert/'))
            environ['alerta.alert_link_prefix'] = cached
        return cached[1] + match[1]
    return urljoin(base_url + '/', path.lstrip('/'))


def base_url():
    return absolute_url(path='')
