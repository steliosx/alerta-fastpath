"""The command-line face of fastpath-cli.

The contract, for a program that calls this tool:
- Standard output has exactly one JSON object for each call, also for an error.
- The exit code is one of core.EXIT; 'fastpath-cli schema' prints the codes and the commands.
- The tool never asks a question. A delete needs --yes. --dry-run sends no change.
- The API key comes from the environment or from a file, never from an argument, and it is
  in no output.
"""
import argparse
import json
import os
import sys
import urllib.parse

from fastpath_cli import __version__
from fastpath_cli.core import EXIT, Client, Failure, is_full_id
from fastpath_cli.routes import COMMANDS, FILTERS

ENV_ENDPOINT, ENV_KEY, ENV_KEY_FILE = "FASTPATH_ENDPOINT", "FASTPATH_KEY", "FASTPATH_KEY_FILE"
DEFAULT_LIMIT, DEFAULT_MAX_CHANGES = 1000, 100
# Names that the server takes out of a filter. As a filter they would select nothing, and the
# server would then give each alert.
NOT_A_FILTER = ("_", "callback", "token", "api-key", "page", "page-size", "limit", "q")
NOT_A_SELECTION = ("sort-by", "group-by", "show-raw-data", "show-history", "q.df")
SEND_FIELDS = ("resource", "event", "environment", "severity", "group", "value", "text", "origin", "type",
               "customer")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Failure("usage", message)


def pairs(values, what):
    out = []
    for value in values or []:
        name, mark, text = value.partition("=")
        if not mark or not name:
            raise Failure("usage", f"{what} must be KEY=VALUE, not '{value}'.")
        out.append((name, text))
    return out


def build_parser():
    parser = Parser(prog="fastpath-cli", description="A headless client for Alerta and Alerta Fastpath. "
                    f"Set {ENV_ENDPOINT} and {ENV_KEY} (or {ENV_KEY_FILE}). The output is JSON.")
    parser.add_argument("--endpoint", help=f"The API URL. Default: the variable {ENV_ENDPOINT}.")
    parser.add_argument("--timeout", type=float, default=30.0, help="Seconds for each request (default 30).")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", metavar="COMMAND", parser_class=Parser)
    commands.add_parser("schema", help="The commands, their arguments and the exit codes, as JSON.")
    for spec in COMMANDS:
        sub = commands.add_parser(spec["name"], help=spec["help"], description=spec["help"])
        if spec.get("id"):
            sub.add_argument("id", help="The id of the alert.")
        if spec.get("filters"):
            sub.add_argument("--filter", "-f", action="append", metavar="KEY=VALUE", help=FILTERS)
            sub.add_argument("--query", "-q", help="A query string of the server, for example 'resource:web*'.")
        if spec.get("top"):
            sub.add_argument("--kind", choices=("count", "flapping", "standing"), default="count")
            sub.add_argument("--n", type=int, default=10, help="The number of rows (default 10).")
        if spec["kind"] == "list":
            sub.add_argument("--limit", type=int, default=DEFAULT_LIMIT,
                             help=f"The most items to give (default {DEFAULT_LIMIT}). 'truncated' tells if more exist.")
            sub.add_argument("--page-size", type=int, default=500, help="Items for each request (default 500).")
            if spec["name"] == "alerts":
                sub.add_argument("--ids-only", action="store_true", help="Give only the id of each alert.")
        if spec["kind"] == "send":
            for name in SEND_FIELDS:
                sub.add_argument("--" + name, required=name in ("resource", "event"))
            sub.add_argument("--service", action="append", help="A service; give the option again for more.")
            sub.add_argument("--tag", action="append", help="A tag; give the option again for more.")
            sub.add_argument("--correlate", action="append", help="An event to correlate with.")
            sub.add_argument("--attribute", action="append", metavar="KEY=VALUE")
            sub.add_argument("--alert-timeout", type=int, help="Seconds until the alert expires.")
            sub.add_argument("--dry-run", action="store_true", help="Show the request; send nothing.")
        if spec["kind"] == "each":
            sub.add_argument("--id", "-i", action="append", help="A full alert id; give the option again for more.")
            sub.add_argument("--filter", "-f", action="append", metavar="KEY=VALUE", help=FILTERS)
            sub.add_argument("--query", "-q", help="A query string of the server.")
            sub.add_argument("--max-changes", type=int, default=DEFAULT_MAX_CHANGES,
                             help="Refuse, and change nothing, when more alerts are selected "
                                  f"(default {DEFAULT_MAX_CHANGES}).")
            sub.add_argument("--dry-run", action="store_true", help="Show the selected alerts; change nothing.")
            sub.add_argument("--no-readback", action="store_true",
                             help="Do not read each alert again after the change.")
            if "action" in spec:
                if spec["action"] is None:
                    sub.add_argument("--name", required=True, help="The name of the action.")
                sub.add_argument("--text", default="", help="The text for the history entry.")
                sub.add_argument("--action-timeout", type=int,
                                 help="Seconds until the action is reverted (ack, shelve).")
            if spec.get("body") == "note":
                sub.add_argument("--text", required=True, help="The text of the note.")
            if spec.get("body") == "tags":
                sub.add_argument("--tag", action="append", required=True, help="A tag; give the option again for more.")
            if spec.get("confirm"):
                sub.add_argument("--yes", action="store_true", help="Confirm the delete.")
    return parser


def schema(parser):
    def arguments(sub):
        out = []
        for action in sub._actions:
            if action.dest in ("help", "version"):
                continue
            out.append({"name": action.option_strings[0] if action.option_strings else action.dest,
                        "required": bool(action.required), "repeat": isinstance(action, argparse._AppendAction),
                        "flag": isinstance(action, argparse._StoreTrueAction),
                        "choices": list(action.choices) if action.choices else None,
                        "default": action.default if isinstance(action.default, (int, float, str)) else None,
                        "help": action.help})
        return out

    subs = next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction)).choices
    by_name = {spec["name"]: spec for spec in COMMANDS}
    return {
        "tool": "fastpath-cli", "version": __version__,
        "environment": {ENV_ENDPOINT: "The API URL.", ENV_KEY: "The API key.",
                        ENV_KEY_FILE: f"A file with the API key, used when {ENV_KEY} is not set."},
        "output": "One JSON object on standard output: {ok, command, ...}. With ok false it has "
                  "error {kind, http, message}.",
        "exit_codes": EXIT,
        "global_arguments": arguments(parser)[:2],
        "commands": [{"name": name, "help": sub.description,
                      "changes_data": bool(by_name.get(name, {}).get("changes")),
                      "method": by_name.get(name, {}).get("method"), "path": by_name.get(name, {}).get("path"),
                      "arguments": arguments(sub)} for name, sub in subs.items()],
    }


def read_key(env):
    key = env.get(ENV_KEY)
    if not key and env.get(ENV_KEY_FILE):
        try:
            with open(env[ENV_KEY_FILE], encoding="utf-8") as handle:
                key = handle.read().strip()
        except OSError as error:
            raise Failure("usage", f"The key file cannot be read: {type(error).__name__}") from None
    return key or None


def filters_of(args):
    query = pairs(getattr(args, "filter", None), "A filter")
    bad = sorted({name for name, _ in query if name in NOT_A_FILTER})
    if bad:
        raise Failure("usage", "Not a filter: " + ", ".join(bad) + ". Use --query, --limit and --page-size.")
    if getattr(args, "query", None):
        query.append(("q", args.query))
    return query


def path_of(spec, **values):
    path = spec["path"]
    for name, value in values.items():
        path = path.replace(f"<{name}>", urllib.parse.quote(str(value), safe=""))
    return path


def run_get(client, spec, args):
    if spec["name"] == "alert":
        return {"alert": client.alert(args.id)}
    query = filters_of(args)
    if spec.get("top"):
        if args.n < 1:
            raise Failure("usage", "--n must be 1 or more.")
        query.append(("page-size", args.n))
        _, answer = client.request("GET", path_of(spec, kind=args.kind), query)
    elif spec.get("id"):
        _, answer = client.request("GET", path_of(spec, alert_id=args.id))
    else:
        _, answer = client.request("GET", spec["path"], query)
    answer.pop("status", None)
    return {"data": answer}


def run_list(client, spec, args):
    if args.limit < 1 or args.page_size < 1:
        raise Failure("usage", "--limit and --page-size must be 1 or more.")
    items, facts = client.pages(spec["path"], spec["key"], filters_of(args), limit=args.limit,
                                page_size=args.page_size)
    if getattr(args, "ids_only", False):
        items = [item.get("id") for item in items]
    return dict(facts, items=items)


def run_send(client, spec, args):
    body = {name: getattr(args, name) for name in SEND_FIELDS if getattr(args, name) is not None}
    for option, field in (("service", "service"), ("tag", "tags"), ("correlate", "correlate")):
        if getattr(args, option):
            body[field] = getattr(args, option)
    if args.attribute:
        body["attributes"] = dict(pairs(args.attribute, "An attribute"))
    if args.alert_timeout is not None:
        body["timeout"] = args.alert_timeout
    if args.dry_run:
        return {"dry_run": True, "request": {"method": "POST", "path": spec["path"], "body": body}}
    status, answer = client.request("POST", spec["path"], body=body)
    # 201 is a stored alert. 202 is an accepted alert that was not stored as sent (for
    # example in a blackout); the message of the server tells the cause.
    return {"dry_run": False, "http": status, "stored": status == 201, "id": answer.get("id"),
            "message": answer.get("message"), "alert": answer.get("alert")}


def selected_ids(client, args):
    """The full ids that a change command will work on. An empty selector is refused."""
    ids = list(dict.fromkeys(i.lower() for i in (args.id or [])))
    query = filters_of(args)
    if ids and query:
        raise Failure("usage", "Give --id or a filter/query, not the two.")
    if not ids and not [name for name, _ in query if name not in NOT_A_SELECTION]:
        raise Failure("usage", "Select the alerts: --id, --filter or --query. An empty selection is refused; "
                               "an option such as sort-by selects nothing.")
    bad = [i for i in ids if not is_full_id(i)]
    if bad:
        raise Failure("usage", "A change needs the full id (36 characters). Not full: " + ", ".join(bad))
    if args.max_changes < 1:
        raise Failure("usage", "--max-changes must be 1 or more.")
    if query:
        items, facts = client.pages("/alerts", "alerts", query, limit=args.max_changes + 1)
        ids = list(dict.fromkeys(str(item.get("id")) for item in items))
        if any(not is_full_id(i) for i in ids):
            raise Failure("unexpected", "The server gave an alert without a full id.")
    if len(ids) > args.max_changes:
        raise Failure("usage", f"More than {args.max_changes} alerts are selected. Nothing was changed. "
                               "Make the selection smaller or increase --max-changes.")
    return ids


def body_of(spec, args):
    if "action" in spec:
        body = {"action": spec["action"] or args.name, "text": args.text}
        if args.action_timeout is not None:
            body["timeout"] = args.action_timeout
        return body
    if spec.get("body") == "note":
        return {"text": args.text}
    if spec.get("body") == "tags":
        return {"tags": args.tag}
    return None


def run_each(client, spec, args):
    if spec.get("confirm") and not (args.yes or args.dry_run):
        raise Failure("usage", "A delete needs --yes (or --dry-run to see the selection).")
    ids = selected_ids(client, args)
    body = body_of(spec, args)
    result = {"dry_run": bool(args.dry_run), "selected": len(ids), "request": {"method": spec["method"],
              "path": spec["path"], "body": body}}
    if args.dry_run:
        return dict(result, would_change=ids)
    changed, failed = [], []
    for alert_id in ids:
        try:
            status, answer = client.request(spec["method"], path_of(spec, alert_id=alert_id), body=body)
        except Failure as failure:
            failed.append(dict(failure.as_dict(), id=alert_id))
            continue
        if status == 202:  # Accepted but not done (the server found a forwarding loop).
            failed.append({"kind": "rejected", "http": 202, "id": alert_id,
                           "message": str(answer.get("message") or "accepted, not done")})
            continue
        entry = {"id": alert_id, "http": status}
        if isinstance(answer.get("note"), dict):
            entry["note_id"] = answer["note"].get("id")
        if not args.no_readback:
            # The change is done. A failed second read is recorded in the entry; it does not
            # move the alert to 'failed', because a second try would do the change again.
            try:
                if spec["method"] == "DELETE":
                    try:
                        client.alert(alert_id)
                        entry["readback_error"] = {"kind": "unexpected", "http": 200,
                                                   "message": "The alert is still there after the delete."}
                    except Failure as gone:
                        if gone.kind != "not_found":
                            raise
                        entry["gone"] = True
                else:
                    entry["status_after"] = client.alert(alert_id).get("status")
            except Failure as failure:
                entry["readback_error"] = failure.as_dict()
        changed.append(entry)
    unread = [entry["id"] for entry in changed if "readback_error" in entry]
    result.update(changed=changed, failed=failed, readback_failed=unread)
    if failed:
        result["exit"] = "partial" if changed else failed[0]["kind"]
    elif unread:
        result["exit"] = "unexpected"
    return result


RUN = {"get": run_get, "list": run_list, "send": run_send, "each": run_each}


def main(argv=None, env=None, out=None):
    """Run one command. Gives the exit code and writes one JSON object to 'out'."""
    env = os.environ if env is None else env
    out = out or sys.stdout
    command = None
    try:
        parser = build_parser()
        args = parser.parse_args(argv)
        command = args.command
        if command is None:
            raise Failure("usage", "Give a command. 'fastpath-cli schema' lists the commands.")
        if command == "schema":
            answer = {"ok": True, "command": command, "schema": schema(parser)}
        else:
            spec = next(s for s in COMMANDS if s["name"] == command)
            endpoint = args.endpoint or env.get(ENV_ENDPOINT)
            if not endpoint:
                raise Failure("usage", f"No endpoint: set {ENV_ENDPOINT} or give --endpoint.")
            client = Client(endpoint, read_key(env), timeout=args.timeout)
            result = RUN[spec["kind"]](client, spec, args)
            kind = result.pop("exit", "ok")
            answer = dict({"ok": kind == "ok", "command": command}, **result)
            if kind != "ok":
                answer["error"] = {"kind": kind, "http": None, "message":
                                   f"{len(result['failed'])} of {result['selected']} alerts failed; the second "
                                   f"read failed for {len(result['readback_failed'])} changed alerts."}
        code = EXIT[answer["error"]["kind"]] if not answer["ok"] else EXIT["ok"]
    except Failure as failure:
        answer, code = {"ok": False, "command": command, "error": failure.as_dict()}, EXIT[failure.kind]
    except Exception as error:  # The output is JSON in each case. The text of the error can hold data.
        answer = {"ok": False, "command": command, "error": {
            "kind": "unexpected", "http": None, "message": f"Fault in the tool: {type(error).__name__}"}}
        code = EXIT["unexpected"]
    json.dump(answer, out, sort_keys=True)
    out.write("\n")
    return code
