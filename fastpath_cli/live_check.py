"""A live check of fastpath-cli against a real Alerta or Alerta Fastpath server.

Use it only on a lab that you can throw away, with a database that has no other data:

    FASTPATH_ENDPOINT=http://127.0.0.1:8080 FASTPATH_KEY=... python -B live_check.py --disposable-lab

Scopes of the key: read:alerts, write:alerts and delete:alerts, and for the list steps
read:heartbeats and read:blackouts. The step for the management status is optional and needs
read:management. An admin key has each of them.

What the check does, and what it does not do:
- Before the first write it reads the three resource names that it will use. The names have
  32 random hex characters. If one name is there, the check stops and writes nothing.
- It sends three alerts. An id is a fixture only after a read shows that the alert has the
  resource name, the event and the tag of this run, is not a duplicate, has its own id as the
  id of the last receipt, and that the id is new. The id of the last receipt is the proof
  that this send made the alert: when the server adds a sent alert to an alert that is there
  (a correlated event), the alert keeps its id, gets the new values and a count of 0, but the
  id of the last receipt is another one. An id that does not pass is in 'unverified_ids' of
  the report and is never changed and never deleted.
- It stops before the changes when the three fixtures are not the complete set that the
  server gives for the three resource names.
- Each change selects the fixtures by their exact ids. The one change by a filter gives the
  three fixture ids with --expect-id, so the tool compares the selection with them in the
  same call and changes nothing when another alert is selected.
- Each change has --accept-prefix-match (see the README of the tool). This check gives it
  only because --disposable-lab says that the database has no other data.
- The cleanup deletes only the verified ids, one read after each delete. It runs also after a
  failed step, and the report tells which ids were deleted and which are left.
- After the cleanup it reads the three resource names one more time. The check passes only
  when that list is complete and empty (with --keep: exactly the fixtures). A fixture that is
  still there goes to 'residual'. An alert that is not a fixture (for example from a send
  whose answer was lost) is in 'unowned_ids'; it is not deleted. A list that cannot be read
  makes the check fail.
- Each output of the tool is searched for the key. That is possible only when the key is in
  FASTPATH_KEY; with a key file the report says 'real_key_checked': false and the check fails.
- The report is printed in each case. It has no key and no endpoint. The exit code is 0 only
  when each needed step passed, the cleanup is complete and no key was seen in an output.
"""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import uuid

HERE = pathlib.Path(__file__).resolve().parent
EVENT = "LabCliCheck"
ACCEPT = "--accept-prefix-match"


class Stop(Exception):
    """A guard failed: no more writes."""


class Check:
    def __init__(self):
        self.steps = []
        self.secrets = [v.strip() for v in (os.environ.get("FASTPATH_KEY"),) if v and v.strip()]
        self.key_seen = False

    def call(self, *argv, env=None):
        """One call of the tool. Gives (exit code, answer). It does not raise: a timeout or an
        output that is not one JSON object gives (None, {})."""
        try:
            done = subprocess.run([sys.executable, "-B", "-m", "fastpath_cli", *argv], cwd=HERE,
                                  capture_output=True, text=True, env=env or os.environ, timeout=120)
        except (subprocess.TimeoutExpired, OSError):
            return None, {}
        both = done.stdout + done.stderr
        secrets = self.secrets + ([env["FASTPATH_KEY"]] if env and env.get("FASTPATH_KEY") else [])
        if any(secret in both for secret in secrets):
            self.key_seen = True
        lines = done.stdout.splitlines()
        try:
            answer = json.loads(lines[0]) if len(lines) == 1 else {}
        except ValueError:
            answer = {}
        return done.returncode, answer if isinstance(answer, dict) else {}

    def step(self, name, passed, **facts):
        self.steps.append(dict({"step": name, "passed": bool(passed)}, **facts))
        return bool(passed)

    def guard(self, name, passed, **facts):
        if not self.step(name, passed, guard=True, **facts):
            raise Stop(name)

    def alert(self, alert_id):
        code, answer = self.call("alert", alert_id)
        found = answer.get("alert")
        return found if code == 0 and isinstance(found, dict) else {}

    def status_of(self, alert_id):
        return self.alert(alert_id).get("status")


def by_resource(names):
    return [x for name in names for x in ("-f", "resource=" + name)]


def expect(ids):
    return [x for i in ids for x in ("--expect-id", i)]


def one(alert_id):
    return ("--id", alert_id, "--max-changes", "1", ACCEPT)


def changed_ids(answer):
    return sorted(c.get("id") for c in answer.get("changed", []) if isinstance(c, dict))


def reads(check, names, ids, marker):
    code, answer = check.call("alerts", *by_resource(names), "--page-size", "2", "--ids-only")
    check.step("list reads each page", code == 0 and sorted(answer.get("items", [])) == sorted(ids)
               and answer.get("truncated") is False and answer.get("pages_read") == 2, exit=code,
               returned=answer.get("returned"), total=answer.get("total"))
    code, answer = check.call("alerts", *by_resource(names), "--limit", "2", "--page-size", "2")
    check.step("list says when it is cut", code == 0 and answer.get("returned") == 2
               and answer.get("truncated") is True, exit=code)
    found = check.alert(ids[0])
    check.step("one alert by its full id", found.get("id") == ids[0] and found.get("status") == "open")
    # The tag filter of the server is a case of its own: the result is recorded, not needed.
    code, answer = check.call("alerts", "-f", "tag=" + marker, "--ids-only")
    check.step("tag filter gives the members", code == 0 and sorted(answer.get("items", [])) == sorted(ids),
               exit=code, http=(answer.get("error") or {}).get("http"), required=False)
    code, answer = check.call("alerts", "-f", "tag=" + marker[:-1], "--ids-only")
    check.step("tag filter gives no alert for another tag", code == 0 and answer.get("items") == [], exit=code,
               http=(answer.get("error") or {}).get("http"), required=False)
    for name in ("environments", "services", "groups", "tags", "heartbeats", "blackouts"):
        code, answer = check.call(name, "--limit", "5")
        check.step("list " + name, code == 0 and isinstance(answer.get("items"), list), exit=code)
    for kind in ("count", "flapping", "standing"):
        code, answer = check.call("top", "--kind", kind, "--n", "3")
        check.step("top " + kind, code == 0, exit=code)
    code, answer = check.call("status")
    check.step("management status (needs read:management)", code == 0, exit=code, required=False)
    code, answer = check.call("alert", str(uuid.uuid4()))
    check.step("an unknown id gives not_found", code == 5 and (answer.get("error") or {}).get("kind") == "not_found",
               exit=code)
    wrong = "lab-wrong-key-" + uuid.uuid4().hex
    code, answer = check.call("count", env=dict(os.environ, FASTPATH_KEY=wrong, FASTPATH_KEY_FILE=""))
    check.step("a wrong key gives unauthorized, and the key is not in the output",
               code == 3 and (answer.get("error") or {}).get("kind") == "unauthorized" and not check.key_seen,
               exit=code)


def changes(check, names, ids, marker):
    all_open = lambda: all(check.status_of(i) == "open" for i in ids)  # noqa: E731
    code, answer = check.call("ack", "--id", ids[0][:8], "--dry-run")  # a dry run: no alert can change
    check.step("a short id is refused for a change", code == 2 and all_open(), exit=code)
    code, answer = check.call("close", *by_resource(names), "--max-changes", "2", "--dry-run")
    check.step("the limit of changes refuses", code == 2 and all_open(), exit=code)
    code, answer = check.call("close", "--id", ids[0], "--max-changes", "1")
    check.step("a change without " + ACCEPT + " is refused", code == 2 and all_open(), exit=code)
    code, answer = check.call("close", *by_resource(names[:2]), *expect(ids), "--max-changes", "3", "--dry-run")
    check.step("a selection that is not the expected set is refused", code == 10 and all_open(), exit=code)
    code, answer = check.call("close", "-f", "id=", "--dry-run")
    check.step("an empty id filter is refused", code == 2, exit=code)
    code, answer = check.call("ack", *one(ids[0]), "--text", "live check", "--action-timeout", "600")
    check.step("ack", code == 0 and changed_ids(answer) == [ids[0]]
               and answer["changed"][0].get("status_after") == "ack" and check.status_of(ids[0]) == "ack", exit=code)
    code, answer = check.call("unack", *one(ids[0]))
    check.step("unack", code == 0 and check.status_of(ids[0]) == "open", exit=code)
    code, answer = check.call("shelve", *one(ids[1]))
    check.step("shelve", code == 0 and check.status_of(ids[1]) == "shelved", exit=code)
    code, answer = check.call("unshelve", *one(ids[1]))
    check.step("unshelve", code == 0 and check.status_of(ids[1]) == "open", exit=code)
    code, answer = check.call("note", *one(ids[0]), "--text", "note " + marker)
    noted = code == 0 and bool(answer.get("changed")) and answer["changed"][0].get("note_confirmed") is True
    code, answer = check.call("notes", ids[0])
    notes = (answer.get("data") or {}).get("notes") or []
    check.step("note and notes", noted and "note " + marker in [n.get("text") for n in notes], exit=code)
    extra = marker + "_extra"
    code, answer = check.call("tag", *one(ids[2]), "--tag", extra)
    check.step("tag", code == 0 and extra in check.alert(ids[2]).get("tags", []), exit=code)
    code, answer = check.call("untag", *one(ids[2]), "--tag", extra)
    tags = check.alert(ids[2]).get("tags")
    check.step("untag", code == 0 and isinstance(tags, list) and extra not in tags and marker in tags, exit=code)
    code, answer = check.call("history", *by_resource(names), "--limit", "200")
    check.step("history has the actions", code == 0 and {"ack", "unack", "shelve", "unshelve"} <=
               {h.get("type") for h in answer.get("items", [])}, exit=code, entries=answer.get("returned"))
    # A second send of the same alert makes a duplicate: the alert keeps its id and gets a new
    # id of the last receipt. That id must be refused for a change.
    code, answer = check.call(*send_arguments(names[2], marker))
    after = check.alert(ids[2])
    receipt = after.get("lastReceiveId")
    check.guard("a second send is a duplicate of the fixture", code == 0 and answer.get("id") == ids[2]
                and after.get("duplicateCount") == 1 and isinstance(receipt, str) and receipt != ids[2], exit=code)
    code, answer = check.call("ack", *one(receipt))
    check.step("the id of a last receipt is refused for a change", code == 10 and all_open(), exit=code)
    # The change by a filter. The tool compares the selection with the fixture ids in the same
    # call (--expect-id), first in a dry run.
    code, answer = check.call("close", *by_resource(names), *expect(ids), "--max-changes", "3", "--dry-run")
    check.guard("dry run gives exactly the fixtures and changes nothing", code == 0
                and sorted(answer.get("would_change", [])) == sorted(ids) and all_open(), exit=code)
    code, answer = check.call("close", *by_resource(names), *expect(ids), "--max-changes", "3", ACCEPT)
    check.step("close by a filter", code == 0 and changed_ids(answer) == sorted(ids)
               and all(check.status_of(i) == "closed" for i in ids), exit=code)


def send_arguments(name, marker):
    return ("send", "--resource", name, "--event", EVENT, "--environment", "Production", "--severity", "minor",
            "--service", "Lab", "--text", "fastpath-cli live check", "--tag", marker, "--alert-timeout", "3600")


def fixtures(check, names, marker, owned, unverified):
    for name in names:
        code, answer = check.call("alerts", "-f", "resource=" + name, "--ids-only")
        check.guard("no alert has the name " + name[-6:], code == 0 and answer.get("items") == []
                    and answer.get("total") == 0, exit=code)
    for name in names:
        code, answer = check.call(*send_arguments(name, marker))
        sent = answer.get("id")
        if not isinstance(sent, str):
            check.guard("send " + name[-6:], False, exit=code, http=answer.get("http"),
                        outcome=(answer.get("error") or {}).get("outcome"))
        unverified.append(sent)
        found = check.alert(sent)
        mine = (code == 0 and answer.get("stored") is True and found.get("id") == sent
                and found.get("resource") == name and found.get("event") == EVENT
                and marker in (found.get("tags") or []) and found.get("duplicateCount") == 0
                and found.get("lastReceiveId") == sent and sent not in owned)
        check.guard("send " + name[-6:] + " made a new alert of this run", mine, exit=code)
        unverified.remove(sent)
        owned.append(sent)
    code, answer = check.call("alerts", *by_resource(names), "--ids-only")
    check.guard("the fixtures are the complete set for the three names", code == 0 and len(set(owned)) == 3
                and sorted(answer.get("items", [])) == sorted(owned) and answer.get("total") == 3, exit=code)


def cleanup(check, owned):
    """Deletes only the verified ids. Gives the facts for the report; it does not raise."""
    facts = {"attempted": True, "deleted": [], "residual": list(owned), "error": None}
    try:
        for alert_id in owned:
            code, answer = check.call("delete", *one(alert_id), "--yes")
            gone = code == 0 and [c.get("id") for c in answer.get("changed", []) if c.get("gone")] == [alert_id]
            if not gone:  # A second look: the delete can be done although its answer was lost.
                code, answer = check.call("alert", alert_id)
                gone = code == 5
            if gone:
                facts["deleted"].append(alert_id)
                facts["residual"].remove(alert_id)
    except Exception as error:  # The report must be printed.
        facts["error"] = type(error).__name__
    return facts


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--disposable-lab", action="store_true",
                        help="Confirm that the server is a lab with a database that has no other data.")
    parser.add_argument("--keep", action="store_true", help="Do not delete the alerts at the end.")
    args = parser.parse_args()
    if not args.disposable_lab:
        parser.error("This check writes alerts. Give --disposable-lab to confirm that the server is a lab.")
    marker = "lab_cli_" + uuid.uuid4().hex
    names = [f"{marker}_{n}" for n in range(3)]
    check, owned, unverified, stopped = Check(), [], [], None
    try:
        code, answer = check.call("config")
        check.guard("config", code == 0 and isinstance(answer.get("data"), dict), exit=code)
        fixtures(check, names, marker, owned, unverified)
        reads(check, names, owned, marker)
        changes(check, names, owned, marker)
    except Stop as stop:
        stopped = str(stop)
    except Exception as error:  # The report must be printed and the cleanup must run.
        stopped = "fault in the check: " + type(error).__name__
        check.step("the check itself", False, error=type(error).__name__)
    done = cleanup(check, owned) if owned and not args.keep else \
        {"attempted": False, "deleted": [], "residual": list(owned), "error": None}
    code, answer = check.call("alerts", *by_resource(names), "--ids-only")
    left = answer.get("items")
    if not (code == 0 and isinstance(left, list) and answer.get("truncated") is False
            and all(isinstance(i, str) for i in left)):
        left = None  # The list cannot be read: nothing is known about what is there.
    unowned = None if left is None else sorted(i for i in left if i not in owned)
    if left is not None and not args.keep:
        for alert_id in [i for i in owned if i in left]:  # It is there, also when the delete said 'gone'.
            if alert_id not in done["residual"]:
                done["residual"].append(alert_id)
            if alert_id in done["deleted"]:
                done["deleted"].remove(alert_id)
    wanted = sorted(owned) if args.keep else []
    check.step("the last list of the three names is complete and has no alert that must not be there",
               left is not None and sorted(left) == wanted, exit=code, readable=left is not None)
    check.step("the key is in no output", bool(check.secrets) and not check.key_seen,
               real_key_checked=bool(check.secrets))
    if not args.keep:
        check.step("the cleanup is complete", not done["residual"] and not unverified and not done["error"])
    needed = [s for s in check.steps if s.get("required", True)]
    report = {"tool": "fastpath-cli live check", "marker": marker, "stopped_at": stopped,
              "fixture_ids": owned, "unverified_ids": unverified, "unowned_ids": unowned,
              "last_list": left, "cleanup": done,
              "real_key_checked": bool(check.secrets),
              "passed": sum(s["passed"] for s in needed), "failed": sum(not s["passed"] for s in needed),
              "optional_failed": [s["step"] for s in check.steps if not s.get("required", True) and not s["passed"]],
              "all_passed": stopped is None and all(s["passed"] for s in needed), "steps": check.steps}
    print(json.dumps(report, indent=1, sort_keys=True))
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
