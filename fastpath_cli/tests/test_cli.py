"""Offline tests of fastpath-cli against a small HTTP server on the loopback interface.

The server here has only what these tests wrote into it. It is not proof that the tool works
with a real Alerta; live_check.py is for that.
"""
import io
import json
import os
import pathlib
import re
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


def new_id(n):
    return str(uuid.UUID(int=n + (0xabc << 100)))


class Server:
    """Alerts in memory with the paging, the id lookup and the error bodies of Alerta."""

    def __init__(self):
        self.alerts = {}
        self.requests = []
        self.fail_next = []  # HTTP statuses to give to the next requests
        self.fail_gets = []  # the same, for GET requests only
        self.loop = set()  # ids for which an action gives 202 and does nothing
        self.wrong_alert = False
        self.reject = set()
        for n in range(1, 8):
            alert_id = new_id(n)
            self.alerts[alert_id] = {"id": alert_id, "resource": f"web{n}", "event": "down", "status": "open",
                                     "severity": "major" if n % 2 else "minor", "environment": "Production",
                                     "tags": [], "history": [], "notes": []}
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
                query = urllib.parse.parse_qs(parts.query)
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                outer.requests.append((method, parts.path, query, body, self.headers.get("Authorization")))
                if outer.fail_next or (method == "GET" and outer.fail_gets):
                    status = (outer.fail_next or outer.fail_gets).pop(0)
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
        for name in ("status", "severity", "resource"):
            if name in query:
                rows = [r for r in rows if r[name] in query[name]]
        return rows

    def route(self, method, path, query, body, auth):
        error = lambda status, message: (status, {"status": "error", "message": message})  # noqa: E731
        if path == "/config":
            return 200, {"endpoint": self.url, "auth_required": True}
        if auth not in ("Key " + KEY, "Key " + READ_KEY):
            # Alerta puts the refused key into the message.
            return error(401, f"API key parameter '{str(auth)[4:]}' is invalid")
        if method != "GET" and auth != "Key " + KEY:
            return error(403, "Missing required scope: write:alerts")
        if path == "/alerts":
            rows = self.matching(query)
            page, size = int(query.get("page", [1])[0]), int(query.get("page-size", [50])[0])
            pages = ((len(rows) - 1) // size) + 1
            if rows and page > pages or page < 1:
                return error(416, f"page out of range: 1-{pages}")
            return 200, {"status": "ok", "page": page, "pageSize": size, "pages": pages, "more": page < pages,
                         "alerts": rows[(page - 1) * size:page * size], "total": len(rows)}
        if path == "/alerts/history":
            page, size = int(query.get("page", [1])[0]), int(query.get("page-size", [50])[0])
            rows = [{"id": a["id"], "n": n} for a in self.alerts.values() for n in range(2)]
            got = rows[(page - 1) * size:page * size]
            return 200, {"status": "ok", "history": got, "total": len(got)}  # no 'more', as in Alerta
        if path == "/alerts/count":
            return 200, {"status": "ok", "total": len(self.matching(query)), "statusCounts": {}}
        if path.startswith("/alerts/topn/"):
            return 200, {"status": "ok", "top10": [{"kind": path.rsplit("/", 1)[1], "n": query["page-size"][0]}]}
        if path == "/alert" and method == "POST":
            if body["resource"].startswith("quiet"):
                return 202, {"status": "ok", "message": "Suppressed alert during blackout period"}
            alert_id = new_id(100 + len(self.alerts))
            self.alerts[alert_id] = dict(body, id=alert_id, status="open", history=[], notes=[])
            return 201, {"status": "ok", "id": alert_id, "alert": self.alerts[alert_id]}
        match = re.fullmatch(r"/alert/([^/]+)(/action|/note|/notes|/tag|/untag)?", path)
        if match:
            wanted, part = match.groups()
            found = [a for i, a in self.alerts.items() if i.startswith(wanted)]  # a prefix matches, as in Alerta
            if self.wrong_alert and method == "GET":
                found = list(self.alerts.values())[-1:]
            if not found:
                return error(404, "not found")
            alert = found[0]
            if method == "GET":
                return (200, {"status": "ok", "notes": alert["notes"]}) if part == "/notes" else \
                       (200, {"status": "ok", "total": 1, "alert": alert})
            if alert["id"] in self.reject:
                return error(400, "a plugin rejected the change")
            if method == "DELETE":
                del self.alerts[alert["id"]]
                return 200, {"status": "ok"}
            if part == "/action" and alert["id"] in self.loop:
                return 202, {"status": "ok", "message": "forwarding loop"}
            if part == "/action":
                alert["status"] = {"ack": "ack", "unack": "open", "shelve": "shelved", "unshelve": "open",
                                   "close": "closed"}.get(body["action"], alert["status"])
                alert["history"].append(body)
                return 200, {"status": "ok"}
            if part == "/note":
                alert["notes"].append({"id": "note-1", "text": body["text"]})
                return 201, {"status": "ok", "id": "note-1", "note": alert["notes"][-1]}
            if part == "/tag":
                alert["tags"] = sorted(set(alert["tags"]) | set(body["tags"]))
            if part == "/untag":
                alert["tags"] = sorted(set(alert["tags"]) - set(body["tags"]))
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
                     ["close", "-f", "bad"], ["delete", "--id", new_id(1)], ["note", "--id", new_id(1)],
                     ["nothing"], []):
            code, answer = self.run_cli(*argv)
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
        self.assertEqual(self.server.requests, [])

    def test_an_action_changes_each_selected_alert_and_reads_it_again(self):
        code, answer = self.run_cli("ack", "--id", new_id(1), "--id", new_id(2), "--text", "by agent",
                                    "--action-timeout", "600")
        self.assertEqual((code, answer["selected"], answer["failed"]), (0, 2, []))
        self.assertEqual([(c["id"], c["http"], c["status_after"]) for c in answer["changed"]],
                         [(new_id(1), 200, "ack"), (new_id(2), 200, "ack")])
        self.assertEqual([c[3] for c in self.changes()], [{"action": "ack", "text": "by agent", "timeout": 600}] * 2)
        code, answer = self.run_cli("action", "--name", "custom", "--id", new_id(1), "--no-readback")
        self.assertNotIn("status_after", answer["changed"][0])
        self.assertEqual(self.changes()[-1][3], {"action": "custom", "text": ""})
        code, answer = self.run_cli("close", "-f", "severity=minor")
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
        code, answer = self.run_cli("ack", "--id", new_id(1), "--id", new_id(2), "--id", new_id(3))
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["partial"], "partial"))
        self.assertEqual([c["id"] for c in answer["changed"]], [new_id(1), new_id(3)])
        self.assertEqual(answer["failed"], [{"id": new_id(2), "kind": "rejected", "http": 400,
                                             "message": "a plugin rejected the change"}])
        code, answer = self.run_cli("ack", "--id", new_id(2))
        self.assertEqual((code, answer["changed"], answer["error"]["kind"]), (core.EXIT["rejected"], [], "rejected"))
        code, answer = self.run_cli("ack", "--id", new_id(99))
        self.assertEqual((code, answer["failed"][0]["kind"]), (core.EXIT["not_found"], "not_found"))

    def test_a_name_that_the_server_ignores_is_not_a_filter(self):
        # The loopback server ignores an unknown name, as Alerta does for these names.
        for name in ("limit", "page", "page-size", "api-key", "token", "callback", "_", "q"):
            for argv in (["close", "-f", name + "=10"], ["alerts", "-f", name + "=10"]):
                code, answer = self.run_cli(*argv)
                self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), argv)
        for name in ("sort-by", "group-by", "show-history", "q.df"):
            code, answer = self.run_cli("close", "-f", name + "=severity")
            self.assertEqual((code, answer["error"]["kind"]), (2, "usage"), name)
            self.assertIn("empty selection", answer["error"]["message"])
        self.assertEqual(self.server.requests, [])
        code, answer = self.run_cli("alerts", "-f", "sort-by=severity", "--limit", "2")  # allowed for a read
        self.assertEqual(code, 0)
        code, answer = self.run_cli("close", "-f", "sort-by=severity", "-f", "severity=minor", "--dry-run")
        self.assertEqual((code, len(answer["would_change"])), (0, 3))
        self.assertEqual(self.changes(), [])

    def test_a_refused_key_is_not_in_the_output(self):
        secret = "wrong-secret-0123456789"
        out = io.StringIO()
        code = cli.main(["alerts"], env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: secret}, out=out)
        self.assertEqual(code, 3)
        self.assertNotIn(secret, out.getvalue())
        self.assertIn("<key>", json.loads(out.getvalue())["error"]["message"])
        out = io.StringIO()
        code = cli.main(["ack", "--id", new_id(1)], env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: secret},
                        out=out)
        self.assertEqual(code, 3)
        self.assertNotIn(secret, out.getvalue())

    def test_a_failed_second_read_does_not_make_the_change_a_failure(self):
        self.server.fail_gets = [500]
        code, answer = self.run_cli("note", "--id", new_id(1), "--text", "one time")
        self.assertEqual((code, answer["error"]["kind"]), (core.EXIT["unexpected"], "unexpected"))
        self.assertEqual((answer["failed"], answer["readback_failed"]), ([], [new_id(1)]))
        entry = answer["changed"][0]
        self.assertEqual((entry["id"], entry["http"], entry["note_id"]), (new_id(1), 201, "note-1"))
        self.assertEqual((entry["readback_error"]["kind"], entry["readback_error"]["http"]), ("server", 500))
        self.assertNotIn("status_after", entry)
        self.assertEqual(len(self.server.alerts[new_id(1)]["notes"]), 1)

    def test_an_accepted_action_that_was_not_done_is_a_failure(self):
        self.server.loop.add(new_id(1))
        code, answer = self.run_cli("ack", "--id", new_id(1))
        self.assertEqual((code, answer["changed"]), (core.EXIT["rejected"], []))
        self.assertEqual(answer["failed"], [{"id": new_id(1), "kind": "rejected", "http": 202,
                                             "message": "forwarding loop"}])
        self.assertEqual(self.server.alerts[new_id(1)]["status"], "open")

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
        code, answer = self.run_cli("note", "--id", new_id(1), "--text", "seen")
        self.assertEqual((answer["changed"][0]["http"], answer["changed"][0]["note_id"]), (201, "note-1"))
        self.run_cli("tag", "--id", new_id(1), "--tag", "a", "--tag", "b")
        self.run_cli("untag", "--id", new_id(1), "--tag", "a")
        self.assertEqual(self.server.alerts[new_id(1)]["tags"], ["b"])
        code, answer = self.run_cli("delete", "--id", new_id(1), "--yes")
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
        self.assertEqual((code, answer["http"], answer["stored"], answer["id"]), (0, 202, False, None))
        self.assertIn("blackout", answer["message"])

    def test_each_kind_of_error_has_its_exit_code(self):
        code, answer = self.run_cli("alerts", env={cli.ENV_ENDPOINT: self.server.url, cli.ENV_KEY: "wrong"})
        self.assertEqual((code, answer["error"]["kind"], answer["error"]["http"]), (3, "unauthorized", 401))
        code, answer = self.run_cli("ack", "--id", new_id(1), env=dict(self.env, **{cli.ENV_KEY: READ_KEY}))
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
        self.server.fail_next = [503]
        code, answer = self.run_cli("ack", "--id", new_id(1), "--no-readback")
        self.assertEqual((code, len(self.server.requests), answer["failed"][0]["http"]), (7, 1, 503))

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
