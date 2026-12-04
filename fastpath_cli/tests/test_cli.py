"""Offline tests of fastpath-cli against a small HTTP server on the loopback interface.

The server here has only what these tests wrote into it. It is not proof that the tool works
with a real Alerta; live_check.py is for that. It copies these rules from the source of the
server, because the tool has a guard against each one:
- a filter name is compared without '!' and without the part after a '.'; some names are
  then ignored, and an unknown name gives HTTP 400;
- 'id' is a start-of-id match apart from the filters, so an empty 'id' matches each alert;
- a full id that is the id of the last receipt of an alert gives that alert, for a read and
  for a change;
- a change or a delete of one alert works on each row whose id starts with the id of the
  alert that was found;
- an action route can refuse (400, 202) before the change or after it was stored; a sent
  alert can be refused (403) after it was stored;
- a sent alert with the resource, event and severity of an alert that is there is a
  duplicate (the count goes up); with another severity it is a correlated event (the count
  goes to 0); the two keep the id and get a new id of the last receipt;
- services, groups and tags come in one answer and ignore 'page';
- the 401 message repeats the first word of the key header.
The tag filter here is a membership test. The PostgreSQL backend of the server does not do
that today for one tag; live_check.py records what a real server does.
"""
import contextlib
import io
import json
import os
import pathlib
import re
import subprocess
import sys
import tempfile
import threading
import unittest
import unittest.mock
import urllib.parse
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from fastpath_cli import cli, core, routes  # noqa: E402

KEY, READ_KEY = "test-key-full", "test-key-read"
IGNORED = ("_", "callback", "token", "api-key", "q", "q.df", "id", "from-date", "to-date", "sort-by", "group-by",
           "page", "page-size", "limit", "show-raw-data", "show-history")
COLUMNS = ("resource", "event", "environment", "severity", "status", "service", "group", "value", "text", "tag",
           "origin", "type", "customer", "attributes")


class BadFilter(Exception):
    pass


def new_id(n):
    return str(uuid.UUID(int=n + (0xabc << 100)))


def receipt_id(n):
    return new_id(5000 + n)


class Server:
    """Alerts in memory with the paging, the id lookup and the error bodies of Alerta."""

    def __init__(self):
        self.alerts = {}
        self.requests = []
        self.fail_next = []  # HTTP statuses to give to the next requests
        self.fail_gets = []  # the same, for GET requests only
        self.fail_writes = []  # the same, for requests that are not GET
        self.fail_readback = []  # the same, for GET requests after the first change
        self.total_offset = 0  # added to the total of /alerts
        self.repeat_first_page = False  # each page of /alerts is the first page
        self.gone_after_page_1 = False  # page 2 of /alerts gives 416
        self.no_id = False  # a stored alert is answered without its id
        self.plant_before_send = False  # an alert with the sent resource appears directly before each send
        self.reject_after = set()  # ids for which an action is stored and then refused with 400
        self.loop_after = set()  # ids for which an action is stored and then answered with 202
        self.send_reject_after = False  # a sent alert is stored and then refused with 403
        self.note_ids_differ = False  # the answer of a new note has two ids that are not the same
        self.drop_after_page_1 = False  # the last alert of a selection goes away after page 1 was read
        self.delete_keeps = False  # a delete is answered as done, and the alert stays
        self.no_list_after_delete = False  # after a delete, a list by resource gives 500
        self.loop = set()  # ids for which an action gives 202 and does nothing
        self.wrong_alert = False
        self.reject = set()
        for n in range(1, 8):
            alert_id = new_id(n)
            self.alerts[alert_id] = {"id": alert_id, "resource": f"web{n}", "event": "down", "status": "open",
                                     "severity": "major" if n % 2 else "minor", "environment": "Production",
                                     "service": ["Web" if n < 4 else "Db"], "group": "g", "attributes": {},
                                     "lastReceiveId": receipt_id(n), "duplicateCount": 0,
                                     "tags": ["odd"] if n % 2 else [], "history": [], "notes": []}
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def answer(self, status, body):
                raw = body if isinstance(body, bytes) else json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def handle_one(self, method):
                parts = urllib.parse.urlsplit(self.path)
                query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                outer.requests.append((method, parts.path, query, body, self.headers.get("Authorization")))
                changed = any(r[0] != "GET" for r in outer.requests[:-1])
                planned = outer.fail_next or (outer.fail_gets if method == "GET" else outer.fail_writes) or \
                    (outer.fail_readback if method == "GET" and changed else None)
                status = planned.pop(0) if planned else None  # None in a list: this request is normal
                if status is not None:
                    if status == "cut500":  # an error with a body that is shorter than its header says
                        self.send_response(500)
                        self.send_header("Content-Length", "100")
                        self.end_headers()
                        self.wfile.write(b'{"status":')
                        self.close_connection = True
                        return None
                    if status == "cut":  # a body that is shorter than its header says
                        self.send_response(200)
                        self.send_header("Content-Length", "100")
                        self.end_headers()
                        self.wfile.write(b'{"status":')
                        self.close_connection = True
                        return None
                    if status == 302:
                        self.send_response(302)
                        self.send_header("Location", outer.url + "/elsewhere")
                        self.send_header("Content-Length", "0")
                        self.end_headers()
                        return None
                    return self.answer(status, b"<html>bad gateway</html>" if status == 502 else
                                       {"status": "error", "message": f"failure {status}"})
                status, answer = outer.route(method, parts.path, query, body, self.headers.get("Authorization"))
                self.answer(status, answer)

            def do_GET(self):
                self.handle_one("GET")

            def do_PUT(self):
                self.handle_one("PUT")

            def do_POST(self):
                self.handle_one("POST")

            def do_DELETE(self):
                self.handle_one("DELETE")

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self):
        self.httpd.shutdown()
        self.httpd.server_close()

    def matching(self, query):
        rows = list(self.alerts.values())
        if "id" in query:
            rows = [r for r in rows if any(r["id"].startswith(i) or r["lastReceiveId"].startswith(i)
                                           for i in query["id"])]
        for field, values in query.items():
            base = field.replace("!", "").split(".")[0]
            if base in IGNORED:
                continue
            if base not in COLUMNS:
                raise BadFilter(field)
            if field.startswith("attributes."):
                rows = [r for r in rows if r["attributes"].get(field.split(".", 1)[1]) == values[0]]
                continue

            def hit(row, column="tags" if base == "tag" else base):
                have = row.get(column)
                if isinstance(have, list):
                    return bool(set(have) & set(values))
                return any(v[1:].lower() in str(have).lower() if v.startswith("~") else have == v for v in values)
            rows = [r for r in rows if hit(r) != field.endswith("!")]
        return rows

    def find(self, wanted):
        if wanted in self.alerts:
            return self.alerts[wanted]
        found = [a for a in self.alerts.values() if a["id"].startswith(wanted)
                 or a["lastReceiveId"].startswith(wanted)]
        return found[0] if found else None

    def route(self, method, path, query, body, auth):
        try:
            return self.route_checked(method, path, query, body, auth)
        except BadFilter as bad:
            return 400, {"status": "error", "message": f"Invalid filter parameter: {bad}"}

    def route_checked(self, method, path, query, body, auth):
        error = lambda status, message: (status, {"status": "error", "message": message})  # noqa: E731
        if path == "/config":
            return 200, {"endpoint": self.url, "auth_required": True}
        if auth not in ("Key " + KEY, "Key " + READ_KEY):
            # Alerta puts the refused key into the message: the first word after 'Key '.
            word = re.match(r"Key (\S+)", str(auth))
            return error(401, f"API key parameter '{word.group(1) if word else None}' is invalid")
        if method != "GET" and auth != "Key " + KEY:
            return error(403, "Missing required scope: write:alerts")
        if path == "/alerts":
            if self.no_list_after_delete and "resource" in query and [r for r in self.requests if r[0] == "DELETE"]:
                return error(500, "the list cannot be read")
            rows = self.matching(query)
            page, size = int(query.get("page", [1])[0]), int(query.get("page-size", [50])[0])
            pages = ((len(rows) - 1) // size) + 1
            if rows and page > pages or page < 1 or (self.gone_after_page_1 and page > 1):
                return error(416, f"page out of range: 1-{pages}")
            start = 0 if self.repeat_first_page else (page - 1) * size
            answer = {"status": "ok", "page": page, "pageSize": size, "pages": pages, "more": page < pages,
                      "alerts": rows[start:start + size], "total": len(rows) + self.total_offset}
            if self.drop_after_page_1 and page == 1 and len(rows) > size:
                del self.alerts[rows[-1]["id"]]
            return 200, answer
        if path in ("/services", "/alerts/groups", "/alerts/tags"):  # one answer, 'page' is ignored
            name = path.rsplit("/", 1)[1]
            rows = [{name[:-1]: f"{name}{n}", "count": 1} for n in range(5)] if self.matching(query) else []
            return 200, {"status": "ok", name: rows, "total": len(rows)}
        if path == "/alerts/history":
            page, size = int(query.get("page", [1])[0]), int(query.get("page-size", [50])[0])
            rows = [{"id": a["id"], "n": n} for a in self.matching(query) for n in range(2)]
            rows += [{"id": a["id"], "type": h["action"]} for a in self.matching(query) for h in a["history"]]
            got = rows[(page - 1) * size:page * size]
            return 200, {"status": "ok", "history": got, "total": len(got)}  # no 'more', as in Alerta
        if path in ("/environments", "/heartbeats", "/blackouts"):
            return 200, {"status": "ok", path[1:]: [], "page": 1, "pageSize": 5, "pages": 0, "more": False,
                         "total": 0}
        if path == "/alerts/count":
            return 200, {"status": "ok", "total": len(self.matching(query)), "statusCounts": {}}
        if path.startswith("/alerts/topn/"):
            return 200, {"status": "ok", "top10": [{"kind": path.rsplit("/", 1)[1], "n": query["page-size"][0]}]}
        if path == "/alert" and method == "POST":
            if body["resource"].startswith("quiet"):
                return 202, {"status": "ok", "message": "Suppressed alert during blackout period"}
            if self.plant_before_send and not [a for a in self.alerts.values() if a["resource"] == body["resource"]]:
                old = str(uuid.uuid4())  # another sender was first, with another severity
                self.alerts[old] = dict(body, id=old, severity="critical", status="open", history=[], notes=[],
                                        lastReceiveId=old, duplicateCount=3, attributes={}, tags=[])
            same = [a for a in self.alerts.values() if (a["resource"], a["event"]) == (body["resource"],
                                                                                    body["event"])]
            if same:  # 201 with the id that is there
                alert = same[0]
                if alert["severity"] == body.get("severity"):
                    alert["duplicateCount"] += 1
                else:  # a correlated event: the new values, and the count starts again
                    alert.update(severity=body.get("severity"), duplicateCount=0,
                                 tags=sorted(set(alert["tags"]) | set(body.get("tags", []))))
                alert["lastReceiveId"] = str(uuid.uuid4())
                return 201, {"status": "ok", "id": alert["id"], "alert": alert}
            alert_id = new_id(100 + len(self.alerts) + len(self.requests))
            self.alerts[alert_id] = dict({"tags": [], "severity": None, "attributes": {}}, **body, id=alert_id,
                                         status="open", history=[], notes=[], lastReceiveId=alert_id,
                                         duplicateCount=0)
            if self.no_id:
                return 201, {}
            if self.send_reject_after:
                return error(403, "a plugin rejected the alert after it was stored")
            return 201, {"status": "ok", "id": alert_id, "alert": self.alerts[alert_id]}
        match = re.fullmatch(r"/alert/([^/]+)(/action|/note|/notes|/tag|/untag)?", path)
        if match:
            wanted, part = match.groups()
            alert = self.find(wanted)  # the start of an id and the id of a last receipt match, as in Alerta
            if self.wrong_alert and method == "GET":
                alert = list(self.alerts.values())[-1]
            if alert is None:
                return error(404, "not found")
            if method == "GET":
                return (200, {"status": "ok", "notes": alert["notes"]}) if part == "/notes" else \
                       (200, {"status": "ok", "total": 1, "alert": alert})
            if alert["id"] in self.reject:
                return error(400, "a plugin rejected the change")
            if part == "/action" and alert["id"] in self.loop:
                return 202, {"status": "ok", "message": "forwarding loop"}
            if part == "/note":  # a note is stored with the id of the alert that was found
                note = {"id": f"note-{len(alert['notes']) + 1}-{alert['id'][-4:]}", "text": body["text"]}
                alert["notes"].append(note)
                return 201, {"status": "ok", "id": "note-0" if self.note_ids_differ else note["id"], "note": note}
            # The statement of the server: WHERE id = the id OR id LIKE the id and more text.
            for row in [a for a in self.alerts.values() if a["id"].startswith(alert["id"])]:
                if method == "DELETE":
                    if not self.delete_keeps:
                        del self.alerts[row["id"]]
                elif part == "/action":
                    row["status"] = {"ack": "ack", "unack": "open", "shelve": "shelved", "unshelve": "open",
                                     "close": "closed"}.get(body["action"], row["status"])
                    row["history"].append(body)
                elif part == "/tag":
                    row["tags"] = sorted(set(row["tags"]) | set(body["tags"]))
                elif part == "/untag":
                    row["tags"] = sorted(set(row["tags"]) - set(body["tags"]))
            if part == "/action" and alert["id"] in self.reject_after:
                return error(400, "a plugin rejected the change after it was stored")
            if part == "/action" and alert["id"] in self.loop_after:
                return 202, {"status": "ok", "message": "forwarding loop"}
            return 200, {"status": "ok"}
        return error(404, "no such route")


class CliTests(unittest.TestCase):
    def setUp(self):
        self.server = Server()
        self.addCleanup(self.server.close)
        self.env = {cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: KEY}

    def run_cli(self, *argv, env=None):
        out = io.StringIO()
        code = cli.main(list(argv), env=self.env if env is None else env, out=out)
        lines = out.getvalue().splitlines()
        self.assertEqual(len(lines), 1, "exactly one line of output")
        answer = json.loads(lines[0])
        self.assertNotIn(KEY, lines[0])
        self.assertEqual(answer["ok"], code == 0)
        return code, answer

    def do(self, *argv, env=None):
        """A change command with the option that each change needs."""
        return self.run_cli(*argv, cli.ACCEPT, env=env)

    def changes(self):
        return [r for r in self.server.requests if r[0] != "GET"]

    def test_a_list_reads_each_page_and_says_when_it_is_cut(self):
        code, answer = self.run_cli("alerts", "--page-size", "3")
        self.assertEqual((code, answer["returned"], answer["total"], answer["truncated"], answer["pages_read"]),
                         (0, 7, 7, False, 3))
        self.assertEqual([a["id"] for a in answer["items"]], list(self.server.alerts))
        code, answer = self.run_cli("alerts", "--limit", "5", "--page-size", "3", "--ids-only")
        self.assertEqual((answer["returned"], answer["truncated"], answer["total"]), (5, True, 7))
        self.assertEqual(answer["items"], list(self.server.alerts)[:5])
        code, answer = self.run_cli("alerts", "-f", "severity=minor", "--limit", "3")
        self.assertEqual((answer["returned"], answer["truncated"]), (3, False))
        code, answer = self.run_cli("alerts", "-f", "status=closed")
        self.assertEqual((code, answer["items"], answer["total"], answer["truncated"]), (0, [], 0, False))
        query = self.server.requests[-1][2]
        self.assertEqual(query["status"], ["closed"])

    def test_a_list_without_a_more_field_is_read_until_a_short_page(self):
        code, answer = self.run_cli("history", "--page-size", "5")
        self.assertEqual((answer["returned"], answer["truncated"], answer["total"]), (14, False, None))
        code, answer = self.run_cli("history", "--page-size", "7")  # the last full page needs one more read
        self.assertEqual((answer["returned"], answer["truncated"], answer["pages_read"]), (14, False, 3))
        code, answer = self.run_cli("history", "--limit", "4", "--page-size", "4")
        self.assertEqual((answer["returned"], answer["truncated"]), (4, True))

    def test_reads_give_the_answer_of_the_server(self):
        code, answer = self.run_cli("count", "-f", "severity=major")
        self.assertEqual((code, answer["data"]["total"]), (0, 4))
        code, answer = self.run_cli("top", "--kind", "flapping", "--n", "3")
        self.assertEqual(answer["data"]["top10"], [{"kind": "flapping", "n": "3"}])
        code, answer = self.run_cli("config", env={cli.ENV_ENDPOINT: self.server.url})
        self.assertEqual((code, answer["data"]["auth_required"]), (0, True))
        code, answer = self.run_cli("alert", new_id(2))
        self.assertEqual(answer["alert"]["resource"], "web2")
        code, answer = self.run_cli("notes", new_id(2))
        self.assertEqual(answer["data"]["notes"], [])

    def test_another_alert_than_the_requested_one_is_refused(self):
        self.server.wrong_alert = True
        code, answer = self.run_cli("alert", new_id(2))
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["unexpected"], "unexpected"))

    def test_a_change_needs_a_full_id_and_a_selection(self):
        for argv in (["ack", "--id", new_id(1)[:8]], ["ack"], ["ack", "--id", new_id(1), "-f", "status=open"],
                     ["ack", "--query", " "], ["ack", "--id", new_id(1), "--max-changes", "0"],
                     ["ack", "--id", new_id(1), "--id", new_id(2), "--max-changes", "1"],
                     ["close", "-f", "bad"], ["delete", "--id", new_id(1)], ["note", "--id", new_id(1)],
                     ["nothing"], []):
            code, answer = self.run_cli(*argv)
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
        self.assertEqual(self.server.requests, [])

    def test_an_action_changes_each_selected_alert_and_reads_it_again(self):
        code, answer = self.do("ack", "--id", new_id(1), "--id", new_id(2), "--text", "by agent",
                                    "--action-timeout", "600")
        self.assertEqual((code, answer["selected"], answer["failed"]), (0, 2, []))
        self.assertEqual([(c["id"], c["http"], c["status_after"]) for c in answer["changed"]],
                         [(new_id(1), 200, "ack"), (new_id(2), 200, "ack")])
        self.assertEqual([c[3] for c in self.changes()], [{"action": "ack", "text": "by agent", "timeout": 600}] * 2)
        code, answer = self.do("action", "--name", "custom", "--id", new_id(1), "--no-readback")
        self.assertNotIn("status_after", answer["changed"][0])
        self.assertEqual(self.changes()[-1][3], {"action": "custom", "text": ""})
        code, answer = self.do("close", "-f", "severity=minor")
        self.assertEqual((answer["selected"], {c["status_after"] for c in answer["changed"]}), (3, {"closed"}))

    def test_a_dry_run_and_the_limit_of_changes_send_no_change(self):
        code, answer = self.run_cli("shelve", "-f", "severity=major", "--dry-run")
        self.assertEqual((code, answer["dry_run"], len(answer["would_change"])), (0, True, 4))
        self.assertEqual(answer["request"], {"method": "PUT", "path": "/alert/<alert_id>/action",
                                             "body": {"action": "shelve", "text": ""}})
        code, answer = self.run_cli("close", "-f", "severity=major", "--max-changes", "3")
        self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))
        self.assertIn("Nothing was changed", answer["error"]["message"])
        code, answer = self.run_cli("delete", "-f", "severity=major", "--dry-run")
        self.assertEqual(len(answer["would_change"]), 4)
        code, answer = self.run_cli("send", "--resource", "r", "--event", "e", "--dry-run", "--tag", "a")
        self.assertEqual(answer["request"]["body"], {"resource": "r", "event": "e", "tags": ["a"]})
        self.assertEqual(self.changes(), [])
        self.assertEqual({a["status"] for a in self.server.alerts.values()}, {"open"})

    def test_a_partial_failure_names_each_alert_and_has_its_own_exit_code(self):
        self.server.reject.add(new_id(2))
        code, answer = self.do("tag", "--tag", "t", "--id", new_id(1), "--id", new_id(2), "--id", new_id(3))
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["partial"], "partial"))
        self.assertEqual([c["id"] for c in answer["changed"]], [new_id(1), new_id(3)])
        self.assertEqual(answer["failed"], [{"id": new_id(2), "kind": "rejected", "http": 400,
                                             "outcome": "not_done", "message": "a plugin rejected the change"}])
        self.assertEqual((answer["uncertain"], answer["not_attempted"], answer["accepted_prefix_match"]),
                         ([], [], True))
        code, answer = self.do("tag", "--tag", "t", "--id", new_id(2))
        self.assertEqual((code, answer["changed"], answer["error"]["kind"]), (core.EXIT["rejected"], [], "rejected"))
        self.server.requests.clear()
        code, answer = self.do("ack", "--id", new_id(1), "--id", new_id(99))  # refused before a change
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["not_found"], "not_found"))
        self.assertEqual(self.changes(), [])

    def test_a_change_is_refused_without_the_option_for_the_prefix_rule_of_the_server(self):
        for argv in (["ack", "--id", new_id(1)], ["close", "-f", "severity=minor"],
                     ["delete", "--id", new_id(1), "--yes"], ["note", "--id", new_id(1), "--text", "x"],
                     ["tag", "--id", new_id(1), "--tag", "x"], ["untag", "--id", new_id(1), "--tag", "odd"]):
            code, answer = self.run_cli(*argv)
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
            self.assertIn(cli.ACCEPT, answer["error"]["message"])
            code, answer = self.run_cli(*argv, "--dry-run")  # a dry run does not need it
            self.assertEqual(code, 0, argv)
        self.assertEqual(self.changes(), [])

    def test_an_id_that_the_server_finds_for_two_alerts_is_refused(self):
        # The change statement of the server would work on the two rows.
        longer = new_id(1) + "-copy"
        self.server.alerts[longer] = dict(self.server.alerts[new_id(1)], id=longer, lastReceiveId=longer)
        for argv in (["ack", "--id", new_id(1)], ["delete", "--id", new_id(1), "--yes"],
                     ["close", "-f", "resource=web1"], ["tag", "--id", new_id(1), "--tag", "x", "--dry-run"]):
            code, answer = self.do(*argv)
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"), argv)
            self.assertIn("Nothing was changed.", answer["error"]["message"])
        self.assertEqual(self.changes(), [])
        self.assertEqual({a["status"] for a in self.server.alerts.values()}, {"open"})
        del self.server.alerts[longer]
        # The second row comes after the selection was checked: the check directly before the
        # change request finds it.
        target = core.Client.exact_target
        calls = []

        def late(client, alert_id):
            calls.append(alert_id)
            if len(calls) == 2:
                self.server.alerts[longer] = dict(self.server.alerts[new_id(1)], id=longer, lastReceiveId=longer)
            return target(client, alert_id)
        with unittest.mock.patch.object(core.Client, "exact_target", late):
            code, answer = self.do("ack", "--id", new_id(1))
        self.assertEqual((code, answer["changed"], answer["failed"][0]["outcome"]), (10, [], "not_done"))
        self.assertEqual(self.changes(), [])

    def test_the_expected_ids_must_be_exactly_the_selection(self):
        minor = [new_id(n) for n in (2, 4, 6)]
        expect = [x for i in minor for x in ("--expect-id", i)]
        for more in ([], ["--dry-run"]):
            code, answer = self.do("close", "-f", "severity=minor", *expect[:4], *more)  # one id is not expected
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"))
            code, answer = self.do("close", "-f", "severity=minor", *expect, "--expect-id", new_id(1), *more)
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"))
        code, answer = self.do("close", "--id", new_id(2), "--expect-id", new_id(2))
        self.assertEqual(code, 2)
        self.assertEqual(self.changes(), [])
        code, answer = self.do("close", "-f", "severity=minor", *expect)
        self.assertEqual((code, [c["id"] for c in answer["changed"]]), (0, minor))

    def test_the_loopback_server_has_the_filter_rules_of_alerta(self):
        client = core.Client(self.server.url, KEY)
        for name in ("limit.x", "page!", "sort-by.a!", "from-date", "id"):  # ignored, or an empty id
            _, answer = client.request("GET", "/alerts", [(name, "")])
            self.assertEqual(answer["total"], 7, name)
        with self.assertRaises(core.Failure) as caught:
            client.request("GET", "/alerts", [("nothing", "1")])
        self.assertEqual(caught.exception.http, 400)
        _, answer = client.request("GET", "/alert/" + receipt_id(3))
        self.assertEqual(answer["alert"]["id"], new_id(3))

    def test_a_selector_that_the_server_can_ignore_is_refused_before_a_request(self):
        for name in ("limit", "page", "page-size", "api-key", "token", "callback", "_", "q", "limit!", "page.x",
                     "q.df", "api-key.a!"):
            for argv in (["close", "-f", name + "=10"], ["alerts", "-f", name + "=10"]):
                code, answer = self.run_cli(*argv)
                self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
        for selector in ("id=", "id=" + new_id(1)[:4], "id!=x", "id.x=1", "from-date=never", "to-date=",
                         "sort-by=severity", "group-by=status", "show-history=true", "createTime=1", "repeat=true",
                         "duplicateCount=0", "attributes=x", "attributes.=x", "attributes.a.b=x", "nothing=1",
                         " status=open", "status!!=open", "resource=", "resource=~", "status!=", "severity= ",
                         "service.x=Web", "tag=odd", "tag!=odd", "type=x", "service!=Web", "resource=~web",
                         "resource!=~web", "correlate=x"):
            for more in ([], ["-f", "severity=minor"], ["--dry-run"]):
                code, answer = self.do("close", "-f", selector, *more)
                self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), selector)
        for argv in (["close", "--query", "resource:web1"], ["close", "-q", "web", "-f", "severity=minor"],
                     ["close", "-f", "attributes.a=1", "-f", "attributes.a=2"]):
            code, answer = self.do(*argv)
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
        self.assertEqual(self.server.requests, [])
        code, answer = self.run_cli("alerts", "-f", "sort-by=severity", "--limit", "2")  # allowed for a read
        self.assertEqual(code, 0)
        code, answer = self.run_cli("alerts", "-q", "web", "-f", "resource=~WEB", "-f", "tag=odd", "--limit", "2")
        self.assertEqual(code, 0)
        code, answer = self.run_cli("close", "-f", "severity!=major", "-f", "resource=web4", "-f", "resource=web6",
                                    "-f", "resource=web1", "-f", "service=Db", "--dry-run")
        self.assertEqual((code, answer["would_change"]), (0, [new_id(4), new_id(6)]))
        self.assertEqual(self.changes(), [])

    def test_a_selection_that_does_not_agree_with_the_total_changes_nothing(self):
        self.server.repeat_first_page = True  # pages that overlap hide alerts when the ids are made unique
        client_pages = core.Client.pages

        def small_pages(client, path, key, query=None, limit=None, page_size=500):
            return client_pages(client, path, key, query, limit, 2)
        with unittest.mock.patch.object(core.Client, "pages", small_pages):
            code, answer = self.do("close", "-f", "severity=major", "--max-changes", "3")  # the total is 4
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))
            code, answer = self.do("close", "-f", "severity=major", "--max-changes", "4")  # the same two ids
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"))
            self.server.repeat_first_page, self.server.gone_after_page_1 = False, True
            code, answer = self.do("close", "-f", "severity=major")
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"))
        self.server.gone_after_page_1 = False
        for offset in (1, -1):
            self.server.total_offset = offset
            for more in ([], ["--dry-run"]):
                code, answer = self.do("close", "-f", "severity=minor", *more)
                self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"), offset)
        self.server.total_offset = 200  # the total is over the limit, the page is not
        code, answer = self.do("close", "-f", "severity=minor")
        self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))
        # The list becomes shorter between two pages, with no alert two times: the ids and the
        # last total agree (3), but the first page said 4.
        self.server.total_offset, self.server.drop_after_page_1 = 0, True
        with unittest.mock.patch.object(core.Client, "pages", small_pages):
            code, answer = self.do("close", "-f", "severity=major", "--max-changes", "3")
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))  # the first total was over the limit
            self.assertEqual(len(self.server.alerts), 6)
            code, answer = self.do("close", "-f", "severity=minor", "--max-changes", "3")  # 3, then 2
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"))
        self.assertEqual(self.changes(), [])
        self.assertEqual({a["status"] for a in self.server.alerts.values()}, {"open"})

    def test_the_id_of_a_last_receipt_is_refused_for_a_change(self):
        for more in ([], ["--dry-run"], ["--no-readback"]):
            code, answer = self.do("ack", "--id", new_id(1), "--id", receipt_id(1), *more)
            self.assertEqual((code, answer["error"]["kind"]), (10, "unexpected"), more)
            self.assertIn(new_id(1), answer["error"]["message"])
            self.assertIn("Nothing was changed.", answer["error"]["message"])
        code, answer = self.do("delete", "--id", receipt_id(2), "--yes")
        self.assertEqual(code, 10)
        self.assertEqual(self.changes(), [])
        self.assertEqual(len(self.server.alerts), 7)
        code, answer = self.run_cli("alert", receipt_id(2))  # also a read does not give another alert
        self.assertEqual(code, 10)

    def test_a_list_in_one_answer_is_read_one_time(self):
        for name in ("services", "groups", "tags"):
            self.server.requests.clear()
            code, answer = self.run_cli(name, "--limit", "5")  # the answer has exactly 'limit' items
            self.assertEqual((code, answer["returned"], answer["total"], answer["truncated"]), (0, 5, 5, False), name)
            code, answer = self.run_cli(name, "--limit", "2")
            self.assertEqual((answer["returned"], answer["total"], answer["truncated"]), (2, 5, True), name)
            code, answer = self.run_cli(name)
            self.assertEqual((answer["returned"], answer["truncated"]), (5, False), name)
            self.assertEqual(len(self.server.requests), 3)
            self.assertFalse([r for r in self.server.requests if "page" in r[2] or "page-size" in r[2]])
            code, answer = self.run_cli(name, "--page-size", "2")
            self.assertEqual(code, 2)

    def test_a_tag_filter_gives_a_member_and_not_another_alert(self):
        code, answer = self.run_cli("alerts", "-f", "tag=odd", "--ids-only")
        self.assertEqual(answer["items"], [new_id(n) for n in (1, 3, 5, 7)])
        code, answer = self.run_cli("alerts", "-f", "tag=od", "--ids-only")
        self.assertEqual((code, answer["items"]), (0, []))

    def test_history_is_cut_only_when_one_more_entry_was_seen(self):
        for limit, size, want in ((14, 7, (14, False)), (14, 500, (14, False)), (13, 500, (13, True)),
                                  (7, 7, (7, True)), (15, 5, (14, False)), (10, 5, (10, True)), (1, 1, (1, True))):
            code, answer = self.run_cli("history", "--limit", str(limit), "--page-size", str(size))
            self.assertEqual((answer["returned"], answer["truncated"]), want, (limit, size))
        code, answer = self.run_cli("history", "-f", "resource=web1", "--limit", "2")  # exactly two entries
        self.assertEqual((answer["returned"], answer["truncated"], answer["total"]), (2, False, None))
        code, answer = self.run_cli("alerts", "--limit", "7", "--page-size", "7")  # a list with 'more'
        self.assertEqual((answer["returned"], answer["truncated"], answer["pages_read"]), (7, False, 1))

    def test_an_action_or_a_send_that_is_refused_has_an_unknown_result(self):
        before, after, loop = new_id(1), new_id(2), new_id(3)
        self.server.reject, self.server.reject_after, self.server.loop_after = {before}, {after}, {loop}
        self.server.loop.add(new_id(4))
        code, answer = self.do("ack", "--id", before, "--id", after, "--id", loop, "--id", new_id(4))
        self.assertEqual((code, answer["changed"]), (core.EXIT["rejected"], []))
        self.assertEqual([(f["id"], f["http"], f["outcome"], f["now"]["status"]) for f in answer["failed"]],
                         [(before, 400, "unknown", "open"), (after, 400, "unknown", "ack"),
                          (loop, 202, "unknown", "ack"), (new_id(4), 202, "unknown", "open")])
        self.assertEqual(answer["uncertain"], [before, after, loop, new_id(4)])
        code, answer = self.do("ack", "--id", before, "--no-readback")
        self.assertNotIn("now", answer["failed"][0])
        code, answer = self.do("ack", "--id", before, env=dict(self.env, **{cli.ENV_KEY: READ_KEY}))
        self.assertEqual((code, answer["failed"][0]["outcome"]), (4, "not_done"))  # the check of the key is first
        self.server.send_reject_after = True
        code, answer = self.run_cli("send", "--resource", "after1", "--event", "down")
        self.assertEqual((code, answer["error"]["http"], answer["error"]["outcome"]), (4, 403, "unknown"))
        self.assertIn("before you send it again", answer["error"]["message"])
        self.assertEqual(len([a for a in self.server.alerts.values() if a["resource"] == "after1"]), 1)
        self.server.note_ids_differ = True
        code, answer = self.do("note", "--id", new_id(5), "--text", "x")
        self.assertEqual((code, answer["failed"][0]["outcome"], answer["uncertain"]), (10, "unknown", [new_id(5)]))
        code, answer = self.do("note", "--id", before, "--text", "x")  # the plugins of a note run before it
        self.assertEqual((code, answer["failed"][0]["outcome"]), (6, "not_done"))

    def test_the_result_tells_a_refusal_from_an_unknown_result(self):
        ids = [new_id(n) for n in (1, 2, 3)]
        argv = ["tag", "--tag", "t", "--id", ids[0], "--id", ids[1], "--id", ids[2]]
        for fault, kind, http in ((503, "server", 503), ("cut500", "server", 500)):
            self.server.fail_writes = [fault]  # for the first change
            self.server.reject = {ids[1]}
            code, answer = self.do(*argv)
            self.assertEqual(code, core.EXIT["partial"], fault)
            self.assertEqual([(f["id"], f["kind"], f["http"], f["outcome"]) for f in answer["failed"]],
                             [(ids[0], kind, http, "unknown"), (ids[1], "rejected", 400, "not_done")])
            self.assertEqual((answer["uncertain"], answer["not_attempted"]), ([ids[0]], []))
            self.assertEqual([c["id"] for c in answer["changed"]], [ids[2]])
        self.server.reject = set()
        self.server.fail_writes = ["cut"]  # the answer of the first change is lost
        code, answer = self.do(*argv)
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["network"], "network"))
        self.assertEqual((answer["changed"], answer["uncertain"], answer["not_attempted"]), ([], [ids[0]], ids[1:]))
        self.assertEqual(len(self.changes()), 7)
        calls = []

        def faulty(client, spec, args, alert_id, body):
            calls.append(alert_id)
            if len(calls) == 2:
                raise ZeroDivisionError
            return {"id": alert_id, "http": 200}
        with unittest.mock.patch.object(cli, "change_one", faulty):
            code, answer = self.do(*argv)
        self.assertEqual((code, answer["changed"]), (core.EXIT["partial"], [{"id": ids[0], "http": 200}]))
        self.assertEqual((answer["uncertain"], answer["not_attempted"]), ([ids[1]], [ids[2]]))
        self.server.fail_writes = [200]  # a note that is answered with 200, not with 201
        code, answer = self.do("note", "--id", ids[0], "--text", "x")
        self.assertEqual((code, answer["failed"][0]["outcome"], answer["uncertain"]), (10, "unknown", [ids[0]]))
        self.server.no_id = True
        code, answer = self.run_cli("send", "--resource", "r", "--event", "e")
        self.assertEqual((code, answer["error"]["http"], answer["error"]["outcome"]), (10, 201, "unknown"))
        self.server.no_id, self.server.fail_writes = False, [503]
        code, answer = self.run_cli("send", "--resource", "r", "--event", "e")
        self.assertEqual((code, answer["error"]["outcome"]), (7, "unknown"))
        self.server.fail_writes = [400]  # a refusal of a send can come after the alert is stored
        code, answer = self.run_cli("send", "--resource", "r", "--event", "e")
        self.assertEqual((code, answer["error"]["outcome"]), (6, "unknown"))
        code, answer = self.run_cli("send", "--resource", "r", "--event", "e",
                                    env=dict(self.env, **{cli.ENV_KEY: "wrong"}))
        self.assertEqual((code, answer["error"]["outcome"]), (3, "not_done"))
        code, answer = self.run_cli("count", env=dict(self.env, **{cli.ENV_KEY: "wrong"}))
        self.assertNotIn("outcome", answer["error"])  # a read has no outcome

    def test_help_and_version_are_json(self):
        for argv in (["--help"], ["ack", "--help"], ["alerts", "-h"]):
            code, answer = self.run_cli(*argv, env={})
            self.assertEqual(code, 0)
            self.assertIn("usage: fastpath-cli", answer["help"])
        code, answer = self.run_cli("--version", env={})
        self.assertEqual((code, answer["version"]), (0, cli.__version__))
        self.assertEqual(self.server.requests, [])

    def test_a_key_with_a_space_in_it_is_refused_and_no_part_of_it_is_shown(self):
        left, right = "synthetic-left-0123456789", "synthetic-right-9876543210"
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "key")
            for text in (left + " " + right, left + "\n" + right, left + "\t" + right, left + "\x00", left + "\u00e9"):
                with open(path, "w", encoding="utf-8") as handle:
                    handle.write(text)
                for env in ({cli.ENV_KEY: text}, {cli.ENV_KEY_FILE: path}):
                    for argv in (["alerts"], ["ack", "--id", new_id(1)]):
                        out, err = io.StringIO(), io.StringIO()
                        with contextlib.redirect_stderr(err):
                            code = cli.main(argv, env=dict(env, **{cli.ENV_ENDPOINT: self.server.url}), out=out)
                        self.assertEqual((code, json.loads(out.getvalue())["error"]["kind"]), (2, "usage"))
                        self.assertNotIn(left, out.getvalue() + err.getvalue())
                        self.assertNotIn(right, out.getvalue() + err.getvalue())
            with open(path, "w", encoding="utf-8") as handle:
                handle.write("  \n")
            code, answer = self.run_cli("count", env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY_FILE: path})
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))
        self.assertEqual(self.server.requests, [])
        code, answer = self.run_cli("count", env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: f"  {KEY}\r\n"})
        self.assertEqual((code, self.server.requests[-1][4]), (0, "Key " + KEY))  # spaces at the ends are removed

    def test_a_refused_key_is_not_in_the_output(self):
        secret = "wrong-secret-0123456789"
        out = io.StringIO()
        code = cli.main(["alerts"], env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: secret}, out=out)
        self.assertEqual(code, 3)
        self.assertNotIn(secret, out.getvalue())
        self.assertEqual(json.loads(out.getvalue())["error"]["message"], "The server refused the API key.")
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = cli.main(["ack", "--id", new_id(1)],
                            env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: secret}, out=out)
        self.assertEqual(code, 3)
        self.assertNotIn(secret, out.getvalue() + err.getvalue())
        code, answer = self.run_cli("alerts", env={cli.ENV_ENDPOINT: self.server.url})
        self.assertEqual((code, answer["error"]["message"]), (3, "The server needs an API key."))

    def test_a_failed_second_read_does_not_make_the_change_a_failure(self):
        self.server.fail_readback = [500]
        code, answer = self.do("note", "--id", new_id(1), "--text", "one time")
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["unexpected"], "unexpected"))
        self.assertEqual((answer["failed"], answer["readback_failed"]), ([], [new_id(1)]))
        entry = answer["changed"][0]
        self.assertEqual((entry["id"], entry["http"], entry["note_id"]), (new_id(1), 201, "note-1-0001"))
        self.assertNotIn("note_confirmed", entry)
        self.assertEqual((entry["readback_error"]["kind"], entry["readback_error"]["http"]), ("server", 500))
        self.assertNotIn("status_after", entry)
        self.assertEqual(len(self.server.alerts[new_id(1)]["notes"]), 1)

    def test_a_broken_answer_and_a_redirect_give_json_and_an_exit_code(self):
        self.server.fail_next = ["cut", "cut"]
        code, answer = self.run_cli("count")
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["network"], "network"))
        self.server.fail_next = [302]
        self.server.requests.clear()
        code, answer = self.run_cli("count")
        self.assertEqual((code, answer["error"]["kind"], answer["error"]["http"]), (10, "unexpected", 302))
        self.assertEqual([r[1] for r in self.server.requests], ["/alerts/count"])  # the redirect was not followed
        with unittest.mock.patch.dict(cli.RUN, {"get": lambda *a: 1 / 0}):
            code, answer = self.run_cli("count")
        self.assertEqual((code, answer["error"]["message"]), (10, "Fault in the tool: ZeroDivisionError"))

    def test_notes_tags_and_delete(self):
        code, answer = self.do("note", "--id", new_id(1), "--text", "seen")
        self.assertEqual(answer["changed"], [{"id": new_id(1), "http": 201, "note_id": "note-1-0001",
                                              "note_confirmed": True}])
        self.do("tag", "--id", new_id(1), "--tag", "a", "--tag", "b")
        self.do("untag", "--id", new_id(1), "--tag", "a")
        self.assertEqual(self.server.alerts[new_id(1)]["tags"], ["b", "odd"])
        code, answer = self.do("delete", "--id", new_id(1), "--yes")
        self.assertEqual((code, answer["changed"]), (0, [{"id": new_id(1), "http": 200, "gone": True}]))
        self.assertNotIn(new_id(1), self.server.alerts)

    def test_send_tells_a_stored_alert_from_an_accepted_one(self):
        code, answer = self.run_cli("send", "--resource", "db1", "--event", "down", "--severity", "major",
                                    "--service", "Web", "--attribute", "team=ops", "--alert-timeout", "60")
        self.assertEqual((code, answer["http"], answer["stored"]), (0, 201, True))
        self.assertTrue(core.is_full_id(answer["id"]))
        self.assertEqual(self.changes()[-1][3], {"resource": "db1", "event": "down", "severity": "major",
                                                 "service": ["Web"], "attributes": {"team": "ops"}, "timeout": 60})
        code, answer = self.run_cli("send", "--resource", "quiet1", "--event", "down")
        self.assertEqual((code, answer["http"], answer["stored"], answer["id"]), (0, 202, None, None))
        self.assertIn("blackout", answer["message"])

    def test_each_kind_of_error_has_its_exit_code(self):
        code, answer = self.run_cli("alerts", env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: "wrong"})
        self.assertEqual((code, answer["error"]["kind"], answer["error"]["http"]), (3, "unauthorized", 401))
        code, answer = self.do("ack", "--id", new_id(1), env=dict(self.env, **{cli.ENV_KEY: READ_KEY}))
        self.assertEqual((code, answer["failed"][0]["kind"]), (4, "forbidden"))
        code, answer = self.run_cli("alert", new_id(99))
        self.assertEqual((code, answer["error"]["kind"]), (5, "not_found"))
        self.server.fail_next = [500]
        code, answer = self.run_cli("count")
        self.assertEqual((code, answer["error"]["kind"], answer["error"]["message"]), (7, "server", "failure 500"))
        code, answer = self.run_cli("count", env={cli.ENV_ENDPOINT: "http://127.0.0.1:9", cli.ENV_KEY: KEY})
        self.assertEqual((code, answer["error"]["kind"]), (8, "network"))
        for env in ({}, {cli.ENV_ENDPOINT: "ftp://x"}, {cli.ENV_ENDPOINT: "not a url"}):
            code, answer = self.run_cli("count", env=env)
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))

    def test_a_read_is_tried_again_and_a_change_is_not(self):
        self.server.fail_next = [503]
        code, answer = self.run_cli("count")
        self.assertEqual((code, len(self.server.requests)), (0, 2))
        self.server.fail_next = [502, 502]
        code, answer = self.run_cli("count")
        self.assertEqual((code, answer["error"]["kind"], answer["error"]["message"]), (7, "server", "HTTP 502"))
        self.server.requests.clear()
        self.server.fail_writes = [503]
        code, answer = self.do("ack", "--id", new_id(1), "--no-readback")
        self.assertEqual((code, len(self.changes()), answer["failed"][0]["http"]), (7, 1, 503))

    def test_the_key_comes_from_a_file_and_is_in_no_output(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "key")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(KEY + "\n")
            code, answer = self.run_cli("count", env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY_FILE: path})
            self.assertEqual(code, 0)
            code, answer = self.run_cli("count", env={cli.ENV_ENDPOINT: self.server.url,
                                                      cli.ENV_KEY_FILE: path + "-none"})
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"))
        self.assertEqual(self.server.requests[0][4], "Key " + KEY)
        self.assertNotIn("key", repr(core.Client(self.server.url, KEY)).lower().replace("client", ""))
        options = [a["name"] for c in self.run_cli("schema")[1]["schema"]["commands"] for a in c["arguments"]]
        self.assertFalse([o for o in options if "key" in o.lower()])

    def test_the_schema_has_each_command_and_the_exit_codes(self):
        code, answer = self.run_cli("schema", env={})
        schema = answer["schema"]
        self.assertEqual(schema["exit_codes"], core.EXIT)
        names = [c["name"] for c in schema["commands"]]
        self.assertEqual(names, ["schema"] + [c["name"] for c in routes.COMMANDS])
        by_name = {c["name"]: c for c in schema["commands"]}
        self.assertTrue(by_name["ack"]["changes_data"])
        self.assertFalse(by_name["alerts"]["changes_data"])
        self.assertEqual((by_name["delete"]["method"], by_name["delete"]["path"]), ("DELETE", "/alert/<alert_id>"))
        for name in ("ack", "note", "tag", "delete", "send"):
            self.assertIn("--dry-run", [a["name"] for a in by_name[name]["arguments"]], name)
        self.assertEqual(len(set(core.EXIT.values())), len(core.EXIT))


class LiveCheckTests(unittest.TestCase):
    """live_check.py against the loopback server. It shows that the script runs and that its
    guards stop it; it is not a live result."""

    def setUp(self):
        self.server = Server()
        self.addCleanup(self.server.close)

    def run_check(self, *argv):
        env = dict(os.environ, **{cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: KEY, cli.ENV_KEY_FILE: ""})
        done = subprocess.run([sys.executable, "-B", str(HERE.parent / "live_check.py"), *argv],
                              capture_output=True, text=True, env=env, timeout=300)
        self.assertNotIn(KEY, done.stdout + done.stderr)
        return done.returncode, json.loads(done.stdout) if done.stdout.startswith("{") else None

    def test_it_passes_and_leaves_no_alert(self):
        before = dict(self.server.alerts)
        code, report = self.run_check("--disposable-lab")
        failed = [s for s in report["steps"] if not s["passed"] and s.get("required", True)]
        self.assertEqual((code, failed, report["stopped_at"]), (0, [], None))
        self.assertEqual(report["optional_failed"], ["management status (needs read:management)"])
        self.assertEqual((len(report["fixture_ids"]), report["unverified_ids"], report["unowned_ids"]), (3, [], []))
        self.assertTrue(report["real_key_checked"])
        self.assertEqual(sorted(report["cleanup"]["deleted"]), sorted(report["fixture_ids"]))
        self.assertEqual(self.server.alerts, before)
        touched = {r[1].split("/")[2] for r in self.server.requests if r[0] != "GET" and r[1] != "/alert"}
        self.assertEqual(touched, set(report["fixture_ids"]))  # no change outside the fixtures

    def test_it_needs_the_confirmation(self):
        code, report = self.run_check()
        self.assertEqual((code, report, self.server.requests), (2, None, []))

    def test_a_correlated_alert_is_not_a_fixture_and_is_not_deleted(self):
        # Another sender makes an alert with the name of the run after the first read. The
        # send of the check is then a correlated event: the alert keeps its id.
        self.server.plant_before_send = True
        code, report = self.run_check("--disposable-lab")
        self.assertEqual(code, 1)
        self.assertIn("made a new alert of this run", report["stopped_at"])
        self.assertEqual((report["fixture_ids"], len(report["unverified_ids"])), ([], 1))
        other = self.server.alerts[report["unverified_ids"][0]]
        # The alert has each mark of the run but one: the id of its last receipt.
        self.assertEqual((other["resource"].startswith(report["marker"]), other["event"], other["duplicateCount"],
                          report["marker"] in other["tags"]), (True, "LabCliCheck", 0, True))
        self.assertNotEqual(other["lastReceiveId"], other["id"])
        self.assertEqual((report["unowned_ids"], report["last_list"]), ([other["id"]], [other["id"]]))
        self.assertEqual(report["cleanup"]["attempted"], False)
        self.assertEqual([r[:2] for r in self.server.requests if r[0] != "GET"], [("POST", "/alert")])
        self.assertEqual(len(self.server.alerts), 8)

    def test_a_last_list_that_cannot_be_read_fails_the_check(self):
        self.server.no_list_after_delete = True
        code, report = self.run_check("--disposable-lab")
        failed = [s["step"] for s in report["steps"] if not s["passed"] and s.get("required", True)]
        self.assertEqual((code, report["last_list"], report["unowned_ids"], len(self.server.alerts)),
                         (1, None, None, 7))
        self.assertEqual(failed, ["the last list of the three names is complete and has no alert that must "
                                  "not be there"])

    def test_a_fixture_that_is_there_after_its_delete_is_in_the_residual_list(self):
        self.server.delete_keeps = True
        code, report = self.run_check("--disposable-lab")
        failed = [s["step"] for s in report["steps"] if not s["passed"]]
        self.assertEqual((code, report["cleanup"]["deleted"]), (1, []))
        self.assertEqual(sorted(report["cleanup"]["residual"]), sorted(report["fixture_ids"]))
        self.assertEqual(sorted(report["last_list"]), sorted(report["fixture_ids"]))
        self.assertIn("the cleanup is complete", failed)
        self.assertIn("the last list of the three names is complete and has no alert that must not be there", failed)

    def test_a_send_with_a_lost_answer_leaves_an_alert_that_the_report_names(self):
        self.server.no_id = True
        code, report = self.run_check("--disposable-lab")
        self.assertEqual((code, report["fixture_ids"], len(report["unowned_ids"])), (1, [], 1))
        self.assertIn(report["unowned_ids"][0], self.server.alerts)  # it is reported, not deleted
        self.assertEqual([r[0] for r in self.server.requests if r[0] != "GET"], ["POST"])

    def test_a_key_from_a_file_cannot_be_searched_for_and_the_check_says_so(self):
        with tempfile.TemporaryDirectory() as folder:
            path = os.path.join(folder, "key")
            with open(path, "w", encoding="utf-8") as handle:
                handle.write(KEY)
            env = dict(os.environ, **{cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: "", cli.ENV_KEY_FILE: path})
            done = subprocess.run([sys.executable, "-B", str(HERE.parent / "live_check.py"), "--disposable-lab"],
                                  capture_output=True, text=True, env=env, timeout=300)
        report = json.loads(done.stdout)
        failed = [s["step"] for s in report["steps"] if not s["passed"] and s.get("required", True)]
        self.assertEqual((done.returncode, report["real_key_checked"], failed),
                         (1, False, ["the key is in no output"]))
        self.assertEqual(len(self.server.alerts), 7)

    def test_a_failed_change_does_not_stop_the_report_or_the_cleanup(self):
        self.server.fail_writes = [None, None, None, "cut", 503]
        code, report = self.run_check("--disposable-lab")
        self.assertEqual(code, 1)
        self.assertEqual(sorted(report["cleanup"]["deleted"]), sorted(report["fixture_ids"]))
        self.assertEqual((len(report["fixture_ids"]), report["cleanup"]["residual"], len(self.server.alerts)),
                         (3, [], 7))


class RouteTests(unittest.TestCase):
    def test_each_route_of_the_server_has_a_command_or_a_stated_cause(self):
        root = HERE.parent.parent / "alerta"
        if not root.is_dir():
            self.skipTest("the server source is not here")
        found = set()
        for path in root.rglob("*.py"):
            found |= set(re.findall(r"\.route\('([^']+)'", path.read_text(encoding="utf-8")))
        self.assertGreater(len(found), 80)
        covered = routes.covered_paths()
        self.assertEqual(sorted(found - covered - set(routes.EXCLUDED)), [], "a route with no command and no cause")
        self.assertEqual(sorted((covered | set(routes.EXCLUDED)) - found), [], "the table names a route that is gone")
        self.assertEqual(sorted(covered & set(routes.EXCLUDED)), [])


if __name__ == "__main__":
    unittest.main()
