import inspect
import json
import logging
from time import perf_counter
from typing import Optional, Tuple

from flask import current_app, g

from alerta.app import db, plugins
from alerta.exceptions import (AlertaException, ApiError, BlackoutPeriod,
                               ForwardingLoop, HeartbeatReceived,
                               InvalidAction, RateLimit, RejectException,
                               SoftTimeLimitExceeded)
from alerta.models.alert import Alert
from alerta.models.enums import Scope


def assign_customer(wanted: str = None, permission: str = Scope.admin_alerts) -> Optional[str]:
    customers = g.get('customers', [])
    if wanted:
        if Scope.admin in g.scopes or permission in g.scopes:
            return wanted
        if wanted not in customers:
            raise ApiError(f"not allowed to set customer to '{wanted}'", 400)
        else:
            return wanted
    if customers:
        if len(customers) > 1:
            raise ApiError('must define customer as more than one possibility', 400)
        else:
            return customers[0]
    return None


def _invoke_hook(plugin, stage, *args, config, **kwargs):
    handler = getattr(plugin, stage)
    start = perf_counter() if current_app.config.get('FASTPATH_HOOK_TIMING') else None
    outcome = 'raised'
    try:
        try:
            result = handler(*args, config=config, **kwargs)
        except TypeError:
            if stage not in ('pre_receive', 'post_receive', 'status_change'):
                raise
            # Retry only a legacy signature that cannot accept "config". An
            # exception inside the hook may follow an irreversible external call.
            signature = inspect.signature(handler)
            try:
                signature.bind(*args, config=config, **kwargs)
            except TypeError:
                signature.bind(*args, **kwargs)
            else:
                raise
            result = handler(*args, **kwargs)
        outcome = 'returned'
        return result
    finally:
        if start is not None:
            current_app.logger.info('plugin=%s hook=%s duration_ms=%.3f outcome=%s',
                                    plugin.name, stage, (perf_counter() - start) * 1000, outcome)


def _store_alert(alert):
    match = db.match_for_ingest(alert) if type(alert) is Alert else NotImplemented
    if match is not NotImplemented:
        if match is None:
            return alert.create()
        return alert.deduplicate(match) if match.duplicate else alert.update(match)
    duplicate = alert.is_duplicate()
    if duplicate:
        return alert.deduplicate(duplicate)
    correlated = alert.is_correlated()
    return alert.update(correlated) if correlated else alert.create()


def _plugin_metadata(alert):
    if type(alert) is not Alert:
        return None
    # Database attributes are JSON. Capture nested/in-place changes and distinguish
    # true from 1, which compare equal in Python. Tags have set semantics.
    return (alert.id, alert.customer, set(alert.tags),
            {key: json.dumps(value, sort_keys=True) for key, value in alert.attributes.items()})


def action_metadata_snapshot(alert):
    if not current_app.config.get('FASTPATH_SKIP_UNCHANGED_ACTION_METADATA') or type(alert) is not Alert:
        return None
    # tag() merges using SQL DISTINCT; update_tags() uses a Python set. Older
    # rows can contain duplicates, unordered tags or null-valued attributes.
    if len(alert.tags) > 1 or None in alert.attributes.values():
        return None

    from alerta.app import hooks
    from alerta.plugins.blackout import BlackoutHandler
    from alerta.plugins.essential_outbound import NotificationWebhook
    from alerta.plugins.forwarder import Forwarder
    from alerta.plugins.heartbeat import HeartbeatReceiver
    from alerta.plugins.reject import RejectPolicy
    from alerta.plugins.remote_ip import RemoteIpAddr
    from alerta.utils.hooks import status_change_hook
    from alerta.utils.plugin import Plugins

    registry = current_app.extensions.get('fastpath_plugins') or plugins
    if (type(registry) is not Plugins or registry.rules is not None
            or getattr(plugins.routing, '__func__', None) is not Plugins.routing
            or getattr(registry._route, '__func__', None) is not Plugins._route
            or list(status_change_hook.receivers_for(alert)) != [hooks.process_status_change]):
        return None
    known = (BlackoutHandler, RemoteIpAddr, Forwarder, HeartbeatReceiver, RejectPolicy, NotificationWebhook)
    for plugin in registry.plugins.values():
        if type(plugin) not in known or any(name in vars(plugin) for name in ('take_action', 'status_change')):
            return None
        if type(plugin) is Forwarder and plugin.get_config('FWD_DESTINATIONS', default=[], type=list,
                                                           config=registry.config):
            return None
    return alert, _plugin_metadata(alert)


def action_metadata_unchanged(alert, snapshot):
    return (snapshot is not None and snapshot[0] is alert and snapshot[1] == _plugin_metadata(alert)
            and db.action_metadata_matches(alert))


def _persist_post_receive(alert, previous):
    if previous is not None and type(alert) is Alert and previous[:2] == (alert.id, alert.customer):
        _, _, old_tags, old_attrs = previous
        tags = set(alert.tags)
        changes = {key: value for key, value in alert.attributes.items()
                   if value is not None and old_attrs.get(key) != json.dumps(value, sort_keys=True)}
        removed_attrs = [key for key in old_attrs if alert.attributes.get(key) is None]
        result = db.patch_plugin_fields(alert, sorted(tags - old_tags), sorted(old_tags - tags),
                                        changes, removed_attrs)
        if result is not NotImplemented:
            if result is None:
                raise ApiError('Alert removed during post-receive hooks', 404)
            alert.tags, alert.attributes = result.tags, result.attributes
            return
    alert.update_tags(alert.tags)
    alert.attributes = alert.update_attributes(alert.attributes)


def process_alert(alert: Alert) -> Alert:

    wanted_plugins, wanted_config = plugins.routing(alert)

    skip_plugins = False
    for plugin in wanted_plugins:
        if alert.is_suppressed:
            skip_plugins = True
            break
        try:
            alert = _invoke_hook(plugin, 'pre_receive', alert, config=wanted_config)
        except (RejectException, HeartbeatReceived, BlackoutPeriod, RateLimit, ForwardingLoop, AlertaException):
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise RuntimeError(f"Error while running pre-receive plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running pre-receive plugin '{plugin.name}': {str(e)}")
        if not alert:
            raise SyntaxError(f"Plugin '{plugin.name}' pre-receive hook did not return modified alert")

    try:
        alert = _store_alert(alert)
    except Exception as e:
        raise ApiError(str(e))

    previous = _plugin_metadata(alert)
    outbound = current_app.extensions.get('fastpath_outbound')
    stored_notification = outbound.snapshot(alert) if outbound is not None else None
    wanted_plugins, wanted_config = plugins.routing(alert)

    alert_was_updated: bool = False
    for plugin in wanted_plugins:
        if skip_plugins:
            break
        updated = None
        try:
            if plugin is outbound:
                updated = _invoke_hook(plugin, 'post_receive', alert, config=wanted_config,
                                       stored_notification=stored_notification)
            else:
                updated = _invoke_hook(plugin, 'post_receive', alert, config=wanted_config)
        except AlertaException:
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise ApiError(f"Error while running post-receive plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running post-receive plugin '{plugin.name}': {str(e)}")
        if updated:
            alert = updated
            alert_was_updated = True

    if previous is not None and current_app.extensions.get('fastpath_integrations') and (
            alert.id != previous[0] or alert.customer != previous[1]):
        raise ApiError('A post-receive hook changed the stored alert identity.', 500)
    if alert_was_updated:
        _persist_post_receive(alert, previous)

    return alert


def process_action(alert: Alert, action: str, text: str, timeout: int = None, post_action: bool = False) -> Tuple[Alert, str, str, Optional[int]]:

    previous = None if post_action else action_metadata_snapshot(alert)
    wanted_plugins, wanted_config = plugins.routing(alert)

    updated = None
    alert_was_updated = False
    for plugin in wanted_plugins:
        if alert.is_suppressed:
            break
        try:
            if post_action:
                updated = _invoke_hook(plugin, 'post_action', alert, action, text, timeout=timeout, config=wanted_config)
            else:
                updated = _invoke_hook(plugin, 'take_action', alert, action, text, timeout=timeout, config=wanted_config)
        except NotImplementedError:
            pass  # plugin does not support take_action() method or post_action() method
        except (RejectException, ForwardingLoop, InvalidAction, AlertaException, SoftTimeLimitExceeded):
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise ApiError(f"Error while running action plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running action plugin '{plugin.name}': {str(e)}")

        if isinstance(updated, Alert):
            updated = updated, action, text, timeout
        if isinstance(updated, tuple):
            if len(updated) == 4:
                alert, action, text, timeout = updated
            elif len(updated) == 3:
                alert, action, text = updated
        if updated:
            alert_was_updated = True

    if alert_was_updated and not action_metadata_unchanged(alert, previous):
        alert.update_tags(alert.tags)
        alert.attributes = alert.update_attributes(alert.attributes)

    return alert, action, text, timeout


def process_note(alert: Alert, text: str) -> Tuple[Alert, str]:

    wanted_plugins, wanted_config = plugins.routing(alert)

    updated = None
    alert_was_updated = False
    for plugin in wanted_plugins:
        try:
            updated = _invoke_hook(plugin, 'take_note', alert, text, config=wanted_config)
        except NotImplementedError:
            pass  # plugin does not support take_note() method
        except (RejectException, ForwardingLoop, AlertaException):
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise ApiError(f"Error while running note plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running note plugin '{plugin.name}': {str(e)}")

        if isinstance(updated, Alert):
            updated = updated, text
        if isinstance(updated, tuple) and len(updated) == 2:
            alert, text = updated
        if updated:
            alert_was_updated = True

    if alert_was_updated:
        alert.update_tags(alert.tags)
        alert.update_attributes(alert.attributes)

    return alert, text


def process_status(alert: Alert, status: str, text: str) -> Tuple[Alert, str, str]:

    wanted_plugins, wanted_config = plugins.routing(alert)

    updated = None
    alert_was_updated = False
    for plugin in wanted_plugins:
        if alert.is_suppressed:
            break
        try:
            updated = _invoke_hook(plugin, 'status_change', alert, status, text, config=wanted_config)
        except (RejectException, AlertaException, SoftTimeLimitExceeded):
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise ApiError(f"Error while running status plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running status plugin '{plugin.name}': {str(e)}")
        if updated:
            alert_was_updated = True
            try:
                alert, status, text = updated
            except SoftTimeLimitExceeded:
                raise
            except Exception:
                alert = updated

    if alert_was_updated:
        alert.update_tags(alert.tags)
        alert.attributes = alert.update_attributes(alert.attributes)

    return alert, status, text


def process_delete(alert: Alert) -> bool:

    wanted_plugins, wanted_config = plugins.routing(alert)

    delete = True
    for plugin in wanted_plugins:
        try:
            delete = delete and _invoke_hook(plugin, 'delete', alert, config=wanted_config)
        except NotImplementedError:
            pass  # plugin does not support delete() method
        except (RejectException, AlertaException):
            raise
        except Exception as e:
            if current_app.config['PLUGINS_RAISE_ON_ERROR']:
                raise ApiError(f"Error while running delete plugin '{plugin.name}': {str(e)}")
            else:
                logging.error(f"Error while running delete plugin '{plugin.name}': {str(e)}")

    return delete and alert.delete()
