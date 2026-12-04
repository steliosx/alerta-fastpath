"""A live check of fastpath-cli against a real Alerta or Alerta Fastpath server.

Use it only on a lab that you can throw away:

    FASTPATH_ENDPOINT=http://127.0.0.1:8080 FASTPATH_KEY=... python -B live_check.py --disposable-lab

The key needs the scopes read:alerts and write:alerts, and delete:alerts for the last step
(an admin key has them). The check creates three alerts with a unique resource name that
starts with 'lab_cli_', changes only those alerts, confirms each change by a second read, and
deletes only the ids that it created. It prints one JSON report; the exit code is 0 only when
each step passed. The report has no key and no endpoint.
"""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import uuid

HERE = pathlib.Path(__file__).resolve().parent


def call(*argv, env=None):
    done = subprocess.run([sys.executable, "-B", "-m", "fastpath_cli", *argv], cwd=HERE, capture_output=True,
                          text=True, env=env or os.environ, timeout=120)
    lines = done.stdout.splitlines()
    answer = json.loads(lines[0]) if len(lines) == 1 else {"ok": False, "error": {"kind": "no_json"}}
    return done.returncode, answer


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--disposable-lab", action="store_true", help="Confirm that the server is a lab.")
    parser.add_argument("--keep", action="store_true", help="Do not delete the alerts at the end.")
    args = parser.parse_args()
    if not args.disposable_lab:
        parser.error("This check writes alerts. Give --disposable-lab to confirm that the server is a lab.")
    marker = "lab_cli_" + uuid.uuid4().hex[:12]
    steps, ids = [], []

    def step(name, passed, **facts):
        steps.append(dict({"step": name, "passed": bool(passed)}, **facts))
        return passed

    def status_of(alert_id):
        code, answer = call("alert", alert_id)
        return answer.get("alert", {}).get("status") if code == 0 else None

    try:
        code, answer = call("config")
        step("config without a key field in the output", code == 0 and isinstance(answer.get("data"), dict))
        code, answer = call("count", "-f", "resource=" + marker + "_0")
        step("count before", code == 0 and answer["data"].get("total") == 0, exit=code)
        for n in range(3):
            code, answer = call("send", "--resource", f"{marker}_{n}", "--event", "LabCliCheck", "--environment",
                                "Production", "--severity", "minor", "--service", "Lab", "--text",
                                "fastpath-cli live check", "--tag", marker, "--alert-timeout", "3600")
            if step(f"send {n}", code == 0 and answer.get("stored") and answer.get("id"), exit=code,
                    http=answer.get("http")):
                ids.append(answer["id"])
        if len(ids) != 3:
            raise RuntimeError("the alerts were not stored")
        code, answer = call("alerts", "-f", "tag=" + marker, "--page-size", "2", "--ids-only")
        step("list reads each page", code == 0 and sorted(answer["items"]) == sorted(ids)
             and not answer["truncated"] and answer["pages_read"] == 2, exit=code,
             returned=answer.get("returned"), total=answer.get("total"))
        code, answer = call("alerts", "-f", "tag=" + marker, "--limit", "2", "--page-size", "2")
        step("list says when it is cut", code == 0 and answer["returned"] == 2 and answer["truncated"], exit=code)
        code, answer = call("alert", ids[0])
        step("one alert by its full id", code == 0 and answer["alert"]["id"] == ids[0]
             and answer["alert"]["status"] == "open", exit=code)
        code, answer = call("ack", "--id", ids[0][:8])
        step("a short id is refused for a change", code == 2 and status_of(ids[0]) == "open", exit=code)
        code, answer = call("ack", "-f", "tag=" + marker, "--dry-run")
        step("dry run changes nothing", code == 0 and sorted(answer["would_change"]) == sorted(ids)
             and all(status_of(i) == "open" for i in ids), exit=code)
        code, answer = call("close", "-f", "tag=" + marker, "--max-changes", "2")
        step("the limit of changes refuses and changes nothing", code == 2
             and all(status_of(i) == "open" for i in ids), exit=code)
        code, answer = call("ack", "--id", ids[0], "--text", "live check", "--action-timeout", "600")
        step("ack", code == 0 and answer["changed"][0].get("status_after") == "ack"
             and status_of(ids[0]) == "ack", exit=code)
        code, answer = call("unack", "--id", ids[0])
        step("unack", code == 0 and status_of(ids[0]) == "open", exit=code)
        code, answer = call("shelve", "--id", ids[1])
        step("shelve", code == 0 and status_of(ids[1]) == "shelved", exit=code)
        code, answer = call("unshelve", "--id", ids[1])
        step("unshelve", code == 0 and status_of(ids[1]) == "open", exit=code)
        code, answer = call("note", "--id", ids[0], "--text", "note " + marker)
        noted = code == 0 and answer["changed"][0].get("note_id")
        code, answer = call("notes", ids[0])
        texts = [n.get("text") for n in answer.get("data", {}).get("notes", [])] if code == 0 else []
        step("note and notes", noted and "note " + marker in texts, exit=code)
        code, answer = call("tag", "--id", ids[2], "--tag", marker + "_extra")
        code2, listed = call("alerts", "-f", "tag=" + marker + "_extra", "--ids-only")
        step("tag", code == 0 and code2 == 0 and listed["items"] == [ids[2]], exit=code)
        code, answer = call("untag", "--id", ids[2], "--tag", marker + "_extra")
        code2, listed = call("alerts", "-f", "tag=" + marker + "_extra", "--ids-only")
        step("untag", code == 0 and code2 == 0 and listed["items"] == [], exit=code)
        code, answer = call("history", "-f", "tag=" + marker, "--limit", "200")
        step("history has the actions", code == 0 and {"ack", "unack", "shelve", "unshelve"} <=
             {h.get("type") for h in answer.get("items", [])}, exit=code, entries=answer.get("returned"))
        code, answer = call("close", "-f", "tag=" + marker)
        step("close by a filter", code == 0 and answer["selected"] == 3
             and all(status_of(i) == "closed" for i in ids), exit=code)
        for name in ("environments", "services", "groups", "tags", "heartbeats", "blackouts"):
            code, answer = call(name, "--limit", "5")
            step("list " + name, code == 0 and isinstance(answer.get("items"), list), exit=code)
        for kind in ("count", "flapping", "standing"):
            code, answer = call("top", "--kind", kind, "--n", "3")
            step("top " + kind, code == 0, exit=code)
        code, answer = call("status")
        step("management status (needs admin:management)", code == 0, exit=code, required=False)
        code, answer = call("alert", str(uuid.uuid4()))
        step("an unknown id gives not_found", code == 5 and answer["error"]["kind"] == "not_found", exit=code)
        code, answer = call("count", env=dict(os.environ, FASTPATH_KEY="lab-wrong-key", FASTPATH_KEY_FILE=""))
        step("a wrong key gives unauthorized", code == 3 and answer["error"]["kind"] == "unauthorized", exit=code)
    except Exception as error:  # The report must be printed and the alerts removed in each case.
        step("the check itself", False, error=type(error).__name__, detail=str(error)[:200])
    finally:
        if ids and not args.keep:
            code, answer = call("delete", *[x for i in ids for x in ("--id", i)], "--yes")
            gone = code == 0 and all(c.get("gone") for c in answer.get("changed", []))
            code2, left = call("count", "-f", "tag=" + marker)
            step("delete only the created alerts", gone and code2 == 0 and left["data"].get("total") == 0, exit=code)
    needed = [s for s in steps if s.get("required", True)]
    report = {"tool": "fastpath-cli live check", "marker": marker, "created": len(ids),
              "passed": sum(s["passed"] for s in needed), "failed": sum(not s["passed"] for s in needed),
              "optional_failed": [s["step"] for s in steps if not s.get("required", True) and not s["passed"]],
              "all_passed": all(s["passed"] for s in needed), "steps": steps}
    print(json.dumps(report, indent=1, sort_keys=True))
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
