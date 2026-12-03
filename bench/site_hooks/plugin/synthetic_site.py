"""Synthetic installed site hooks. Only the disposable qualification imports this module."""

import json
import os

import psycopg2
from flask import request

from alerta.fastpath import create_app
from alerta.plugins import PluginBase
from alerta.utils.audit import write_audit_trail


def trace(kind, **fields):
    # Each file has one Gunicorn worker, and the test sends requests sequentially.
    with open(os.environ['SITE_TRACE'], 'a', encoding='utf-8') as out:
        print(json.dumps({'kind': kind, 'step': request.headers.get('X-Trial-Step'), **fields}), file=out)


class SiteHook(PluginBase):
    label = ''

    def stage(self, alert, stage, config, value=None):
        if config.get('SITE_LABEL') != 'night-desk':
            raise ValueError('site configuration was unavailable')
        if self.label == 'check' and alert.attributes.get('siteStage') != 'enrich/' + stage:
            raise ValueError('second plugin did not observe the first plugin mutation')
        trace('hook', plugin=self.label, stage=stage, customer=alert.customer, value=value)
        alert.attributes['siteStage'] = self.label + '/' + stage
        return alert

    def pre_receive(self, alert, *, config):
        self.stage(alert, 'pre_receive', config)
        alert.attributes['siteGroup'] = config['SITE_LABEL']
        return alert

    def post_receive(self, alert, *, config):
        self.stage(alert, 'post_receive', config)
        alert.attributes['siteReceipt'] = alert.last_receive_id
        return alert

    def take_action(self, alert, action, text, *, timeout, config):
        if self.label == 'enrich' and config.get('FASTPATH_SKIP_UNCHANGED_ACTION_METADATA'):
            from alerta.utils.api import action_metadata_snapshot
            trace('metadata_guard', custom_snapshot=action_metadata_snapshot(alert) is not None,
                  tag_count=len(alert.tags), null_attributes=any(x is None for x in alert.attributes.values()))
        self.stage(alert, 'take_action', config, action)
        return alert, action, text + '/' + self.label, timeout

    def status_change(self, alert, status, text, *, config):
        self.stage(alert, 'status_change', config, status)
        return alert, status, text + '/' + self.label

    def post_action(self, alert, action, text, *, timeout, config):
        # A second PostgreSQL session sees only the already committed action.
        if self.label == 'check':
            with psycopg2.connect(config['DATABASE_URL']) as conn, conn.cursor() as cur:
                cur.execute('SELECT status FROM alerts WHERE id=%s AND customer=%s', (alert.id, alert.customer))
                trace('post_action_observer', stored_status=cur.fetchone()[0])
        self.stage(alert, 'post_action', config, action)
        return alert, action, text + '/' + self.label, timeout


class Enrich(SiteHook):
    label = 'enrich'


class Check(SiteHook):
    label = 'check'


def audit(sender, *, event, message, user, customers, resource_id, **kwargs):
    with psycopg2.connect(sender.config['DATABASE_URL']) as conn, conn.cursor() as cur:
        cur.execute('SELECT customer,status FROM alerts WHERE id=%s', (resource_id,))
        visible = cur.fetchone()
    trace('write_audit', event=event, message=message, user=user, customers=customers, id=resource_id,
          committed=list(visible) if visible else None)


def application():
    app = create_app()
    if app.config['SITE_AUDIT']:
        write_audit_trail.connect(audit, sender=app, weak=False)
    return app
