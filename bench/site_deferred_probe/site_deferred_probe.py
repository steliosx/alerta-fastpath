"""Synthetic deployment plugin handing an immutable receipt to a gated background worker."""
from contextlib import closing
from pathlib import Path
import json
import os
import threading
import time

import psycopg2

from alerta.plugins import PluginBase


def read_committed(folder, receipt):
    gate = folder/(receipt+'.release')
    try:
        deadline = time.monotonic()+12
        while not gate.exists():
            if time.monotonic() >= deadline:
                raise TimeoutError('Consumer release timed out')
            time.sleep(.02)
        with closing(psycopg2.connect(os.environ['DATABASE_URL'],connect_timeout=4)) as conn, conn.cursor() as cur:
            cur.execute('SELECT id,customer,last_receive_id,duplicate_count FROM alerts WHERE last_receive_id=%s',(receipt,))
            result=cur.fetchone()
    except Exception as exc:
        result={'error':type(exc).__name__}
    path=folder/(receipt+'.result')
    tmp=path.with_suffix('.writing')
    tmp.write_text(json.dumps(result))
    tmp.replace(path)


class DeferredPageProbe(PluginBase):
    def pre_receive(self, alert, **kwargs):
        return alert

    def status_change(self, alert, status, text, **kwargs):
        # An inactive status hook completes normally in the installed plugin contract.
        return None

    def post_receive(self, alert, **kwargs):
        if alert.resource != 'async-site-target':
            return
        receipt = str(alert.last_receive_id)
        folder = Path(os.environ['LAB_BARRIERS'])
        threading.Thread(target=read_committed,args=(folder,receipt),daemon=True).start()
