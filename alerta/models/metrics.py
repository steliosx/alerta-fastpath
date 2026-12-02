import os
import threading
import time
from functools import wraps

from flask import current_app, has_app_context

from alerta.app import db


class Gauge:

    def __init__(self, group, name, title=None, description=None, value=0):

        self.group = group
        self.name = name
        self.title = title
        self.description = description
        self.type = 'gauge'
        self.value = value

    def serialize(self, format='json'):
        if format == 'prometheus':
            return (
                '# HELP alerta_{group}_{name} {description}\n'
                '# TYPE alerta_{group}_{name} gauge\n'
                'alerta_{group}_{name} {value}\n'.format(
                    group=self.group, name=self.name, description=self.description, value=self.value
                )
            )
        else:
            return {
                'group': self.group,
                'name': self.name,
                'title': self.title,
                'description': self.description,
                'type': self.type,
                'value': self.value
            }

    def __repr__(self):
        return 'Gauge(group={!r}, name={!r}, title={!r}, value={!r})'.format(
            self.group, self.name, self.title, self.value
        )

    @classmethod
    def from_document(cls, doc):
        return Gauge(
            group=doc.get('group'),
            name=doc.get('name'),
            title=doc.get('title', None),
            description=doc.get('description', None),
            value=doc.get('value', None)
        )

    @classmethod
    def from_record(cls, rec):
        return Gauge(
            group=rec.group,
            name=rec.name,
            title=rec.title,
            description=rec.description,
            value=rec.value
        )

    @classmethod
    def from_db(cls, r):
        if isinstance(r, dict):
            return cls.from_document(r)
        elif isinstance(r, tuple):
            return cls.from_record(r)
        else:
            return

    def set(self, value):
        self.value = value
        return Gauge.from_db(db.set_gauge(self))

    @classmethod
    def find_all(cls):
        return [Gauge.from_db(gauge) for gauge in db.get_metrics(type='gauge')]


class Counter:

    def __init__(self, group, name, title=None, description=None, count=0):

        self.group = group
        self.name = name
        self.title = title
        self.description = description
        self.type = 'counter'
        self.count = count

    def serialize(self, format='json'):
        if format == 'prometheus':
            return (
                '# HELP alerta_{group}_{name} {description}\n'
                '# TYPE alerta_{group}_{name} counter\n'
                'alerta_{group}_{name}_total {count}\n'.format(
                    group=self.group, name=self.name, description=self.description, count=self.count
                )
            )
        else:
            return {
                'group': self.group,
                'name': self.name,
                'title': self.title,
                'description': self.description,
                'type': self.type,
                'count': self.count
            }

    def __repr__(self):
        return 'Counter(group={!r}, name={!r}, title={!r}, count={!r})'.format(
            self.group, self.name, self.title, self.count
        )

    @classmethod
    def from_document(cls, doc):
        return Counter(
            group=doc.get('group'),
            name=doc.get('name'),
            title=doc.get('title', None),
            description=doc.get('description', None),
            count=doc.get('count', None)
        )

    @classmethod
    def from_record(cls, rec):
        return Counter(
            group=rec.group,
            name=rec.name,
            title=rec.title,
            description=rec.description,
            count=rec.count
        )

    @classmethod
    def from_db(cls, r):
        if isinstance(r, dict):
            return cls.from_document(r)
        elif isinstance(r, tuple):
            return cls.from_record(r)
        else:
            return

    def inc(self, count=1):
        result = db.inc_counter(Counter(
            group=self.group,
            name=self.name,
            title=self.title,
            description=self.description,
            count=count
        ))
        if isinstance(result, (int, float)):
            self.count = result
        else:
            c = Counter.from_db(result)
            self.count = c.count if c else self.count + count

    @classmethod
    def find_all(cls):
        return [Counter.from_db(counter) for counter in db.get_metrics(type='counter')]


class Timer:

    def __init__(self, group, name, title=None, description=None, count=0, total_time=0):

        self.group = group
        self.name = name
        self.title = title
        self.description = description
        self.type = 'timer'

        self.start = None
        self.count = count
        self.total_time = total_time

    def serialize(self, format='json'):
        if format == 'prometheus':
            return (
                '# HELP alerta_{group}_{name} {description}\n'
                '# TYPE alerta_{group}_{name} summary\n'
                'alerta_{group}_{name}_count {count}\n'
                'alerta_{group}_{name}_sum {total_time}\n'.format(
                    group=self.group, name=self.name, description=self.description, count=self.count, total_time=self.total_time
                )
            )
        else:
            return {
                'group': self.group,
                'name': self.name,
                'title': self.title,
                'description': self.description,
                'type': self.type,
                'count': self.count,
                'totalTime': self.total_time
            }

    def __repr__(self):
        return 'Timer(group={!r}, name={!r}, title={!r}, count={!r}, total_time={!r})'.format(
            self.group, self.name, self.title, self.count, self.total_time
        )

    @classmethod
    def from_document(cls, doc):
        return Timer(
            group=doc.get('group'),
            name=doc.get('name'),
            title=doc.get('title', None),
            description=doc.get('description', None),
            count=doc.get('count', None),
            total_time=doc.get('totalTime', None)
        )

    @classmethod
    def from_record(cls, rec):
        return Timer(
            group=rec.group,
            name=rec.name,
            title=rec.title,
            description=rec.description,
            count=rec.count,
            total_time=rec.total_time
        )

    @classmethod
    def from_db(cls, r):
        if isinstance(r, dict):
            return cls.from_document(r)
        elif isinstance(r, tuple):
            return cls.from_record(r)
        else:
            return

    def _time_in_millis(self):
        return int(round(time.time() * 1000))

    def start_timer(self):
        return self._time_in_millis()

    def stop_timer(self, start, count=1):
        sample = self.sample(start, count)
        t = Timer.from_db(db.update_timer(sample))
        self.count = t.count
        self.total_time = t.total_time

    def sample(self, start, count=1):
        return Timer(self.group, self.name, self.title, self.description, count,
                     self._time_in_millis() - start)

    @classmethod
    def find_all(cls):
        flush_local_timers()
        return [Timer.from_db(timer) for timer in db.get_metrics(type='timer')]


class _PendingTimers:
    def __init__(self):
        self.lock = threading.Lock()
        self.pending = {}


class _TimerBatches:
    """Accumulate decorated-route timers per Flask application and worker PID."""

    def __init__(self, size):
        self.size = size
        self.workers = {}

    def worker(self):
        pid = os.getpid()
        state = self.workers.get(pid)
        if state is None:
            state = self.workers.setdefault(pid, _PendingTimers())
        return state

    def record(self, sample):
        worker = self.worker()
        key = (sample.group, sample.name)
        with worker.lock:
            pending = worker.pending.get(key)
            if pending is None:
                pending = worker.pending[key] = sample
            else:
                pending.count += sample.count
                pending.total_time += sample.total_time
            if pending.count < self.size:
                return
            del worker.pending[key]
        # Once submitted, a failed commit has an unknown outcome. Never replay.
        db.update_timer(pending)

    def flush(self):
        worker = self.worker()
        with worker.lock:
            keys = list(worker.pending)
        for key in keys:
            with worker.lock:
                sample = worker.pending.pop(key, None)
            if sample is not None:
                db.update_timer(sample)


def configure_timer_batches(app):
    size = app.config['FASTPATH_TIMER_BATCH_SIZE']
    if isinstance(size, str) and size.isascii() and size.isdecimal() and len(size) <= 4:
        size = int(size)
    if type(size) is not int or not 1 <= size <= 4096:
        raise ValueError('FASTPATH_TIMER_BATCH_SIZE must be an integer between 1 and 4096.')
    if size > 1:
        app.extensions['alerta.timer_batches'] = _TimerBatches(size)


def flush_local_timers():
    batches = current_app.extensions.get('alerta.timer_batches') if has_app_context() else None
    if batches is not None:
        batches.flush()


def timer(metric):
    def decorated(f):
        @wraps(f)
        def wrapped(*args, **kwargs):
            ts = metric.start_timer()
            response = f(*args, **kwargs)
            batches = current_app.extensions.get('alerta.timer_batches') if has_app_context() else None
            if batches is None:
                metric.stop_timer(ts)
            else:
                batches.record(metric.sample(ts))
            return response
        return wrapped
    return decorated
