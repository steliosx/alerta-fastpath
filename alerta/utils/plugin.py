import logging
from collections import OrderedDict
from importlib.metadata import PackageNotFoundError
from importlib.metadata import entry_points as _entry_points
from typing import TYPE_CHECKING

from flask import Config, Flask, current_app, has_app_context

from alerta.exceptions import SoftTimeLimitExceeded
from alerta.plugins import app

LOG = logging.getLogger('alerta.plugins')

if TYPE_CHECKING:
    from typing import Iterable, Tuple  # noqa

    from alerta.models.alert import Alert  # noqa
    from alerta.plugins import PluginBase  # noqa


class Plugins:

    def __init__(self, *, legacy=True) -> None:
        self.plugins = OrderedDict()  # type: OrderedDict[str, PluginBase]
        self.rules = None  # entry point

        self.config = Config('/')

        if legacy:
            app.init_app()  # fake app for plugin config (deprecated)

    def register(self, app: Flask) -> None:
        if app.extensions.get('fastpath_integrations'):
            registry = Plugins(legacy=False)
            registry._load(app)
            app.extensions['fastpath_plugins'] = registry
        else:
            self._load(app)

    def _load(self, app: Flask) -> None:
        self.config = app.config

        try:
            all_eps = _entry_points(group='alerta.plugins')
        except TypeError:
            all_eps = _entry_points().get('alerta.plugins', [])
        ep_map = {}
        for ep in all_eps:
            LOG.debug(f"Server plugin '{ep.name}' found.")
            ep_map[ep.name] = ep

        for name in self.config['PLUGINS']:
            try:
                plugin = ep_map[name].load()
                if plugin:
                    self.plugins[name] = plugin()
                    LOG.info(f"Server plugin '{name}' loaded.")
            except Exception as e:
                LOG.error(f"Failed to load plugin '{name}': {str(e)}")
        if app.extensions.get('fastpath_integrations') and self.config.get('FASTPATH_OUTBOUND_TARGETS'):
            from alerta.plugins.essential_outbound import NotificationWebhook
            outbound = NotificationWebhook(self.config['FASTPATH_OUTBOUND_TARGETS'])
            self.plugins['fastpath_outbound'] = outbound
            app.extensions['fastpath_outbound'] = outbound
        LOG.info(f"All server plugins enabled: {', '.join(self.plugins.keys())}")
        try:
            try:
                routing_eps = _entry_points(group='alerta.routing', name='rules')
            except TypeError:
                routing_eps = [ep for ep in _entry_points().get('alerta.routing', []) if ep.name == 'rules']
            if routing_eps:
                self.rules = routing_eps[0].load()  # type: ignore
            else:
                raise ImportError('No routing entry point found')
        except (PackageNotFoundError, ImportError):
            LOG.info('No plugin routing rules found. All plugins will be evaluated.')

    def routing(self, alert: 'Alert') -> 'Tuple[Iterable[PluginBase], Config]':
        registry = current_app.extensions.get('fastpath_plugins') if has_app_context() else None
        return (registry or self)._route(alert)

    def _route(self, alert):
        try:
            if self.plugins and self.rules:
                try:
                    r = self.rules(alert, self.plugins, config=self.config)
                except TypeError:
                    r = self.rules(alert, self.plugins)

                if isinstance(r, list):
                    return r, self.config
                else:
                    plugins, config = r
                    return plugins, Config('/', {**self.config, **config})

        except SoftTimeLimitExceeded:
            raise
        except Exception as e:
            LOG.warning(f'Plugin routing rules failed: {e}')

        # default when no routing rules defined
        return self.plugins.values(), self.config
