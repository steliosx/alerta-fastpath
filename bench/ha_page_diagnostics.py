"""Read-only HAProxy and physical PostgreSQL observations for the disposable first-page lab."""
import csv
from hashlib import sha256
from io import StringIO
import json
import socket
import stat
from threading import Event, Lock, Thread
import time


SITES = ('a', 'b')
SERVERS = {('writable', 'a'), ('writable', 'b'),
           ('apps_a', 'app1'), ('apps_a', 'app2'), ('apps_b', 'app1'), ('apps_b', 'app2')}
FIELDS = ('status', 'check_status', 'check_code', 'check_duration', 'check_rise', 'check_fall',
          'check_health', 'last_chk', 'lastchg', 'chkfail', 'chkdown', 'downtime',
          'weight', 'uweight', 'act', 'bck', 'scur', 'qcur', 'stot', 'lbtot',
          'econ', 'eresp', 'wretr', 'wredis', 'hrsp_2xx', 'hrsp_5xx')
CONTROL_INDICES = {1801: 'west', 1802: 'west', 2000: 'east', 2100: 'east'}
SWITCH_CANDIDATES = 1600


def fingerprint(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def add_socket(config_path, socket_path):
    text = config_path.read_text()
    if text.count('global\n') != 1 or 'stats socket' in text:
        raise ValueError('Multiple global sections or an existing socket in the disposable HAProxy configuration')
    config_path.write_text(text.replace('global\n', f'global\n    stats socket {socket_path} mode 600 level user\n', 1))


def servers(path):
    if not stat.S_ISSOCK(path.stat().st_mode) or stat.S_IMODE(path.stat().st_mode) != 0o600:
        raise RuntimeError('Expected a private Unix socket')
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as stream:
        stream.settimeout(2)
        stream.connect(str(path))
        stream.sendall(b'show stat\n')
        stream.shutdown(socket.SHUT_WR)
        result = bytearray()
        while chunk := stream.recv(16384):
            result.extend(chunk)
            if len(result) > 1024 * 1024:
                raise ValueError('Unexpected HAProxy statistics output size')
    return decode_servers(result.decode())


def decode_servers(raw):
    raw = raw.strip().removeprefix('# ')
    reader = csv.DictReader(StringIO(raw))
    if not set(FIELDS) <= set(reader.fieldnames or ()):
        raise ValueError(f'Missing HAProxy statistics fields: {set(FIELDS) - set(reader.fieldnames or ())}')
    rows = {f'{r["pxname"]}/{r["svname"]}': [r[k] for k in FIELDS]
            for r in reader if (r['pxname'], r['svname']) in SERVERS}
    if len(rows) != len(SERVERS):
        raise ValueError('Expected all six HAProxy server records')
    return rows


class StatsTimeline:
    def __init__(self, lab):
        self.paths = {site: lab.root / f'ha-{site}.sock' for site in SITES}
        self.origin = time.monotonic()
        self.stop = Event()
        self.lock = Lock()
        self.samples = []
        self.thread = Thread(target=self.observe, name='read-only-haproxy-observer')

    def snapshot(self, mark=None):
        with self.lock:
            entry = {'ms': round((time.monotonic() - self.origin) * 1000, 3), 'mark': mark}
            for site, path in self.paths.items():
                try:
                    entry[site] = servers(path)
                except (OSError, ValueError, RuntimeError) as exc:
                    entry[site] = {'error': str(exc)}
            self.samples.append(entry)

    def observe(self):
        while not self.stop.wait(.5):
            self.snapshot()

    def __enter__(self):
        self.snapshot('start')
        self.thread.start()
        return self

    def __exit__(self, *unused):
        self.stop.set()
        self.thread.join(6)
        if self.thread.is_alive():
            raise RuntimeError('HAProxy diagnostic reader failed to stop')

    def report(self):
        with self.lock:
            return {'fields': FIELDS, 'sample_interval_seconds': .5, 'records': list(self.samples)}


def initial_rows(lab, row_id):
    # The cutover writer's two directions admit two 400-ID ranges each.
    labels = {row_id(n): 'west' for n in range(1, SWITCH_CANDIDATES + 1)}
    labels.update({row_id(n): label for n, label in CONTROL_INDICES.items()})
    copies = {s: read_rows(lab, s, labels) for s in SITES}
    if copies['a'] != copies['b'] or copies['a'].keys() != labels.keys():
        raise RuntimeError('Initial physical fixture membership differs')
    for ident, (tenant, status, history) in copies['a'].items():
        if (tenant != labels[ident] or status != 'open' or len(history) != 1 or
                (history[0]['id'], history[0]['type'], history[0]['status'], history[0]['text'], history[0]['user'])
                != (ident, 'status', 'open', 'seed', 'fixture')):
            raise ValueError(f'Incorrect seeded ACK control {ident}')
    return copies['a']


def read_rows(lab, site, ids):
    rows = lab.sql(site, """SELECT id,customer,status,to_jsonb(history)
                            FROM alerts WHERE id=ANY(%s) ORDER BY id""", (list(ids),))
    return {ident: [tenant, status, history] for ident, tenant, status, history in rows}


def reconcile_rows(before, actual, attempts, user):
    if len({a.id for a in attempts}) != len(attempts) or not {a.id for a in attempts} <= before.keys():
        raise ValueError('Repeated or unexpected ACK target')
    journal = {a.id: a for a in attempts}
    untouched = {}
    changed_controls = []
    outcomes = []
    for ident, seeded in before.items():
        current = actual.get(ident)
        if ident not in journal:
            untouched[ident] = current
            if current != seeded:
                changed_controls.append(ident)
            continue
        a = journal[ident]
        applied = False
        if current and current[0] == 'west' and current[1] == 'ack' and len(current[2]) == 2:
            history = current[2]
            original = seeded[2][0]
            extra = [h for h in history if h != original]
            applied = (history.count(original) == 1 and len(extra) == 1 and
                       (extra[0]['id'], extra[0]['type'], extra[0]['status'], extra[0]['text'], extra[0]['user'])
                       == (ident, 'ack', 'ack', 'desk-' + ident, user))
        classification = 'applied_once' if applied else 'untouched' if current == seeded else 'invalid'
        outcomes.append({'id': ident, 'put': a.put_status, 'accepted': a.accepted, 'get': a.get_status,
                         'confirmed': a.confirmed, 'classification': classification, 'row': current})
    valid = (actual.keys() == before.keys() and not changed_controls and
             all(r['classification'] == 'applied_once' if r['accepted'] else
                 r['classification'] in ('applied_once', 'untouched') for r in outcomes))
    untouched_before = {ident: before[ident] for ident in untouched}
    return {'valid': valid, 'ids_examined': len(actual), 'attempts': outcomes,
            'untouched_control_count': len(untouched), 'changed_control_ids': changed_controls,
            'controls_before_sha256': fingerprint(untouched_before), 'controls_after_sha256': fingerprint(untouched)}


def reconcile_both(lab, baseline, attempts, row_id, user, fence):
    physical = {s: read_rows(lab, s, baseline) for s in SITES}
    results = {s: reconcile_rows(baseline, rows, attempts, user) for s, rows in physical.items()}
    return {'replay_fence': fence, 'physical_equal': physical['a'] == physical['b'],
            'valid': physical['a'] == physical['b'] and all(v['valid'] for v in results.values()),
            'baseline_for_targets': {a.id: baseline[a.id] for a in attempts},
            'explicit_controls': {row_id(n): {s: rows.get(row_id(n)) for s, rows in physical.items()}
                                  for n in CONTROL_INDICES},
            'members': results}
