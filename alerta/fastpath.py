"""Production application factory for Alerta Fastpath."""

from typing import Any, Dict, Optional

import click
from flask import Flask, Response
from flask.cli import run_command
from flask.helpers import get_debug_flag

from alerta import settings
from alerta.app import _configured_app, _init_app


def create_app(config_override: Optional[Dict[str, Any]] = None, environment: Optional[str] = None) -> Flask:
    """Load the normal Alerta configuration and start a PostgreSQL worker."""
    app = _configured_app(config_override, environment)
    config = app.config

    uri = config['DATABASE_URL']
    if not isinstance(uri, str) or not uri.startswith(('postgresql://', 'postgres://')):
        raise RuntimeError('Fastpath requires a PostgreSQL DATABASE_URL.')
    if config['DATABASE_RAISE_ON_ERROR'] is not True:
        raise RuntimeError('Fastpath requires DATABASE_RAISE_ON_ERROR=True.')
    if config['AUTH_REQUIRED'] is not True:
        raise RuntimeError('Fastpath requires AUTH_REQUIRED=True.')
    if config['ALLOW_READONLY'] is not False:
        raise RuntimeError('Fastpath requires ALLOW_READONLY=False to protect alert reads.')
    value = config['SECRET_KEY']
    secret = value.strip() if isinstance(value, str) else ''
    try:
        secret_length = len(secret.encode('utf-8'))
    except UnicodeEncodeError:
        raise RuntimeError('Fastpath requires SECRET_KEY to contain valid UTF-8 text.') from None
    if secret_length < 32 or secret.casefold() == settings.SECRET_KEY.casefold():
        raise RuntimeError('Fastpath requires a non-default SECRET_KEY of at least 32 UTF-8 bytes excluding padding.')
    if config['DEBUG'] is not False or get_debug_flag():
        raise RuntimeError('Fastpath requires DEBUG=False.')
    # The stock Flask CLI accepts --debugger independently of app.debug.
    ctx = click.get_current_context(silent=True)
    if ctx is not None and ctx.command is run_command and ctx.params.get('debugger'):
        raise RuntimeError('Fastpath requires the Flask interactive debugger to be disabled.')

    from alerta.models.metrics import configure_timer_batches
    configure_timer_batches(app)
    config['ALLOW_APPENGINE_CRON'] = False
    app.extensions['fastpath_integrations'] = True

    if config.get('FASTPATH_OPERATOR_CONSOLE') is True:
        from alerta.views.operator import operator
        app.register_blueprint(operator)
        if config.get('FASTPATH_OPERATOR_REPLAY_ACK') is True:
            from alerta.views.operator_ack import operator_ack
            app.register_blueprint(operator_ack)

    # Flask runs app-level after_request hooks in reverse registration order.
    # Register first so a view or extension cannot leave a cacheable response.
    @app.after_request
    def prevent_response_storage(response: Response) -> Response:
        response.headers['Cache-Control'] = 'private, no-store'
        return response

    return _init_app(app)
