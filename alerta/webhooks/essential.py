"""First-party telemetry receivers. Tenant assignment stays in the authenticated dispatcher."""
import re

from flask import current_app

from alerta.app import alarm_model
from alerta.models.alert import Alert
from alerta.webhooks import WebhookBase


def _text(value, field, *, limit=255):
    if not isinstance(value, str) or not value.strip() or len(value) > limit or '\0' in value:
        raise ValueError(f'Invalid {field}.')
    return value


def _identifier(value, field):
    if type(value) not in (int, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', str(value)):
        raise ValueError(f'Invalid {field}.')
    return str(value)


class ZabbixReceiver(WebhookBase):
    severities = ('indeterminate', 'informational', 'warning', 'minor', 'major', 'critical')

    def incoming(self, path, query_string, payload):
        if path or not isinstance(payload, dict):
            raise ValueError('Expected a Zabbix event object.')
        resource = _text(payload.get('host'), 'host')
        trigger = _identifier(payload.get('trigger_id'), 'trigger_id')
        event_id = _identifier(payload.get('event_id'), 'event_id')
        state, severity = payload.get('event_value'), payload.get('event_nseverity')
        if type(state) not in (int, str) or str(state) not in ('0', '1'):
            raise ValueError('Invalid event_value.')
        if type(severity) not in (int, str) or str(severity) not in ('0', '1', '2', '3', '4', '5'):
            raise ValueError('Invalid event_nseverity.')
        level = self.severities[int(severity)] if int(state) else alarm_model.DEFAULT_NORMAL_SEVERITY
        if level not in alarm_model.Severity:
            raise ValueError('Unsupported mapped severity for this alarm model.')
        return Alert(resource, 'zabbix.trigger.' + trigger, severity=level,
                     service=['Zabbix'], environment=current_app.config['DEFAULT_ENVIRONMENT'],
                     text=_text(payload['text'], 'text', limit=4096) if payload.get('text') else '',
                     attributes={'zabbixTriggerId': trigger, 'zabbixEventId': event_id},
                     origin='Zabbix', event_type='zabbixAlert')


class GenericMapper(WebhookBase):
    fields = {'resource', 'event', 'text', 'value', 'severity'}

    def __init__(self, profiles):
        super().__init__()
        if not isinstance(profiles, dict):
            raise ValueError('FASTPATH_INBOUND_PROFILES must be a mapping.')
        self.profiles = {}
        for name, cfg in profiles.items():
            if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}', name) or not isinstance(cfg, dict):
                raise ValueError('Invalid inbound profile.')
            if set(cfg) != {'fields', 'severities', 'service'}:
                raise ValueError('Specify fields, severities and service on each inbound profile.')
            fields = cfg['fields']
            if not isinstance(fields, dict) or not {'resource', 'event', 'severity'} <= fields.keys() <= self.fields:
                raise ValueError('Invalid inbound field map.')
            paths = {}
            for field, path in fields.items():
                if not isinstance(path, str) or not re.fullmatch(r'[\w-]+(?:\.[\w-]+){0,7}', path):
                    raise ValueError(f'Invalid inbound field path for {field}.')
                paths[field] = path.split('.')
            levels = cfg['severities']
            if not isinstance(levels, dict) or not levels or any(
                not isinstance(key, str) or level not in alarm_model.Severity for key, level in levels.items()
            ):
                raise ValueError('Invalid severity translation.')
            self.profiles[name] = paths, dict(levels), _text(cfg['service'], 'service')

    def incoming(self, path, query_string, payload):
        if path not in self.profiles:
            raise ValueError('Unknown inbound profile.')
        records = payload if isinstance(payload, list) else [payload]
        if not 1 <= len(records) <= 32:
            raise ValueError('Supply between 1 and 32 events.')
        paths, levels, service = self.profiles[path]
        alerts = []
        for record in records:
            data = {}
            for field, keys in paths.items():
                value = record
                for key in keys:
                    if not isinstance(value, dict) or key not in value:
                        raise ValueError(f'Missing mapped {field}.')
                    value = value[key]
                data[field] = _text(value, field, limit=4096 if field in ('text', 'value') else 255)
            if data['severity'] not in levels:
                raise ValueError('Unmapped input severity.')
            data['severity'] = levels[data['severity']]
            alerts.append(Alert(**data, service=[service], origin='mapper/' + path,
                                environment=current_app.config['DEFAULT_ENVIRONMENT']))
        return alerts
