"""A live check of fastpath-cli against a real Alerta or Alerta Fastpath server.

Use it only on a lab that you can throw away, with a database that has no other data:

    FASTPATH_ENDPOINT=http://127.0.0.1:8080 FASTPATH_KEY=... python -B live_check.py --disposable-lab

Scopes of the key: read:alerts and write:alerts (for the sends), and for the list steps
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
- It stops before the next steps when the three fixtures are not the complete set that the
  server gives for the three resource names.
- It sends no change of an alert that is there, makes no note and deletes nothing: this
  version of the tool refuses each such change (see EXACT_WRITES in fastpath_cli/cli.py). The
  check proves the refusal: each change command without --dry-run must give a usage error,
  and the three fixtures must have the same status, tags and notes after it. The selection
  rules are checked with --dry-run.
- So there is no cleanup. The three alerts STAY on the server; that is by design, and it is
  the cause that the lab must be one that you throw away. They have a timeout of one hour;
  the server sets them to 'expired', and later deletes them, only when its housekeeping route
  runs. The report has them in 'retained_ids'.
- At the end it reads the three resource names one more time. The check passes only when
  that list is complete (a total that is a number and is the count of the items, not cut, not
  changed during the read) and has exactly the fixtures. A fixture that is not in the list is
  in 'missing_ids'. An alert that is not a fixture (for example from a send whose answer was
  lost) is in 'unowned_ids'. A list that is not complete makes the check fail, and the three
  lists are then null: nothing is known.
- Each output of the tool is searched for the key. That is possible only when the key is in
  FASTPATH_KEY; with a key file the report says 'real_key_checked': false and the check fails.
- The report is printed in each case. It has no key and no endpoint. The exit code is 0 only
  when each needed step passed and no key was seen in an output.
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


def by_resource(names):
    return [x for name in names for x in ("-f", "resource=" + name)]


def expect(ids):
    return [x for i in ids for x in ("--expect-id", i)]


def complete_list(code, answer):
    """The ids of a list answer of the tool, or None when the answer is not a complete list:
    each item is a text, the list is not cut and did not change during the read, and the
    total of each page is a number that is the count of the items."""
    items, totals = answer.get("items"), answer.get("totals")
    good = (code == 0 and isinstance(items, list) and all(isinstance(i, str) for i in items)
            and answer.get("truncated") is False and answer.get("shrunk") is False
            and answer.get("returned") == len(items) and isinstance(totals, list) and bool(totals)
            and all(isinstance(n, int) and not isinstance(n, bool) and n == len(items)
                    for n in totals + [answer.get("total")]))
    return items if good else None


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


def state(check, ids):
    """What a change would change: the status, the tags and the notes of each fixture."""
    out = []
    for alert_id in ids:
        found = check.alert(alert_id)
        code, answer = check.call("notes", alert_id)
        notes = (answer.get("data") or {}).get("notes") if code == 0 else None
        out.append((found.get("status"), sorted(found.get("tags") or []), notes))
    return out


def refusals(check, names, ids, marker):
    """No step here sends a change of an alert that is there. The one write is a second send."""
    before = state(check, ids)
    check.guard("the fixtures are open and have no note", before == [("open", [marker], [])] * 3)
    same = lambda: state(check, ids) == before  # noqa: E731
    code, answer = check.call("schema")
    facts = (answer.get("schema") or {}).get("changes_of_alerts") or {}
    check.guard("the tool says that it sends no change of an alert", code == 0 and facts.get("enabled") is False,
                exit=code)
    refused = {}
    for argv in (("ack", "--id", ids[0]), ("unack", "--id", ids[0]), ("shelve", "--id", ids[1]),
                 ("unshelve", "--id", ids[1]), ("close", *by_resource(names), *expect(ids)),
                 ("action", "--name", "ack", "--id", ids[0]), ("note", "--id", ids[0], "--text", "note " + marker),
                 ("tag", "--id", ids[2], "--tag", marker + "_extra"), ("untag", "--id", ids[2], "--tag", marker),
                 ("delete", "--id", ids[2], "--yes")):
        code, answer = check.call(*argv)
        refused[argv[0]] = code == 2 and (answer.get("error") or {}).get("kind") == "usage"
    check.step("each change of an alert is refused, and the fixtures are the same", all(refused.values())
               and same(), not_refused=sorted(name for name, good in refused.items() if not good))
    code, answer = check.call("ack", "--id", ids[0][:8], "--dry-run")
    check.step("a short id is refused for a change", code == 2, exit=code)
    code, answer = check.call("close", *by_resource(names), "--max-changes", "2", "--dry-run")
    check.step("the limit of changes refuses", code == 2, exit=code)
    code, answer = check.call("close", *by_resource(names[:2]), *expect(ids), "--max-changes", "3", "--dry-run")
    check.step("a selection that is not the expected set is refused", code == 10, exit=code)
    code, answer = check.call("close", "-f", "id=", "--dry-run")
    check.step("an empty id filter is refused", code == 2, exit=code)
    code, answer = check.call("close", *by_resource(names), *expect(ids), "--max-changes", "3", "--dry-run")
    check.step("a dry run gives exactly the fixtures", code == 0
               and sorted(answer.get("would_change", [])) == sorted(ids), exit=code)
    code, answer = check.call("history", *by_resource(names), "--limit", "200")
    check.step("history", code == 0 and isinstance(answer.get("items"), list), exit=code,
               entries=answer.get("returned"))
    # A second send of the same alert makes a duplicate: the alert keeps its id and gets a new
    # id of the last receipt. That id must be refused as the target of a change (a dry run).
    code, answer = check.call(*send_arguments(names[2], marker))
    after = check.alert(ids[2])
    receipt = after.get("lastReceiveId")
    check.guard("a second send is a duplicate of the fixture", code == 0 and answer.get("id") == ids[2]
                and after.get("duplicateCount") == 1 and isinstance(receipt, str) and receipt != ids[2], exit=code)
    code, answer = check.call("ack", "--id", receipt, "--dry-run")
    check.step("the id of a last receipt is refused for a change", code == 10, exit=code)
    check.step("the fixtures are the same at the end", same())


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
    check.guard("the fixtures are the complete set for the three names", len(set(owned)) == 3
                and sorted(complete_list(code, answer) or []) == sorted(owned), exit=code)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--disposable-lab", action="store_true",
                        help="Confirm that the server is a lab with a database that has no other data.")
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
        refusals(check, names, owned, marker)
    except Stop as stop:
        stopped = str(stop)
    except Exception as error:  # The report must be printed.
        stopped = "fault in the check: " + type(error).__name__
        check.step("the check itself", False, error=type(error).__name__)
    code, answer = check.call("alerts", *by_resource(names), "--ids-only")
    left = complete_list(code, answer)  # None: the list is not complete, and nothing is known.
    retained = None if left is None else sorted(i for i in owned if i in left)
    missing = None if left is None else sorted(i for i in owned if i not in left)
    unowned = None if left is None else sorted(i for i in left if i not in owned)
    check.step("the last list of the three names is complete and has exactly the fixtures",
               left is not None and sorted(left) == sorted(owned), exit=code, readable=left is not None,
               total=answer.get("total"), returned=answer.get("returned"))
    check.step("the key is in no output", bool(check.secrets) and not check.key_seen,
               real_key_checked=bool(check.secrets))
    needed = [s for s in check.steps if s.get("required", True)]
    report = {"tool": "fastpath-cli live check", "marker": marker, "stopped_at": stopped,
              "fixture_ids": owned, "unverified_ids": unverified, "retained_ids": retained,
              "missing_ids": missing, "unowned_ids": unowned, "last_list": left,
              "cleanup": {"attempted": False, "cause": "this version of the tool deletes nothing; the alerts "
                                                       "of the run stay on the lab"},
              "real_key_checked": bool(check.secrets),
              "passed": sum(s["passed"] for s in needed), "failed": sum(not s["passed"] for s in needed),
              "optional_failed": [s["step"] for s in check.steps if not s.get("required", True) and not s["passed"]],
              "all_passed": stopped is None and all(s["passed"] for s in needed), "steps": check.steps}
    print(json.dumps(report, indent=1, sort_keys=True))
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
