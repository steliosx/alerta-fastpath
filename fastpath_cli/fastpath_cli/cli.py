"""The command-line face of fastpath-cli.

The contract, for a program that calls this tool:
- Standard output has exactly one JSON object for each call, also for an error and for
  --help and --version.
- The exit code is one of core.EXIT; 'fastpath-cli schema' prints the codes and the commands.
- The tool never asks a question. A delete needs --yes. --dry-run sends no change.
- This version sends no change of an alert that is there (see EXACT_WRITES below and the
  README): ack, close, note, tag, delete and the like work only with --dry-run. 'send' works.
- The API key comes from the environment or from a file, never from an argument, and it is
  in no output.
"""
import argparse
import json
import os
import re
import sys
import urllib.parse

from fastpath_cli import __version__
from fastpath_cli.core import EXIT, Client, Failure, clean_key, is_full_id
from fastpath_cli.routes import COMMANDS, FILTERS

ENV_ENDPOINT, ENV_KEY, ENV_KEY_FILE = "FASTPATH_ENDPOINT", "FASTPATH_KEY", "FASTPATH_KEY_FILE"
DEFAULT_LIMIT, DEFAULT_MAX_CHANGES = 1000, 100
# Names that the server takes out of a filter. As a filter they would select nothing, and the
# server would then give each alert. The server compares the name without '!' and without the
# part after the first '.', so this tool does the same.
NOT_A_FILTER = ("_", "callback", "token", "api-key", "page", "page-size", "limit", "q")
# The only names that select alerts for a change. Each one is a text column that the
# PostgreSQL backend of the server compares with the value as it is. Not here, and why:
# - id, from-date, to-date: the server reads them apart from the filters, and an empty or
#   wrong value can then select each alert;
# - tag, type: the backend compares them with a wrong type or a wrong column today;
# - a value that starts with '~': a pattern, which can match each alert;
# - a query string (--query): the parser of the server can accept the start of a text and
#   ignore the rest.
WRITE_FILTERS = ("resource", "event", "environment", "severity", "status", "group", "value", "text", "origin",
                 "customer")
WRITE_FILTERS_NO_NOT = ("service",)  # a list column: the backend has no 'not' form for it
ATTRIBUTE_FILTER = re.compile(r"attributes\.[A-Za-z0-9_-]+")
WRITE_FILTER_HELP = ("Filters as KEY=VALUE that select the alerts. Only: " + ", ".join(WRITE_FILTERS)
                     + " (each also as KEY!=VALUE), " + ", ".join(WRITE_FILTERS_NO_NOT) + " and attributes.KEY. "
                     "The value is compared as it is; a value that starts with '~' is refused.")
# The statements of the server that change or delete one alert find it with 'id = TEXT or id
# starts with TEXT' (set_alert, tag_alert, untag_alert, delete_alert and add_history in
# alerta/database/backends/postgres/base.py). They can work on more rows than the one alert
# that the handler found, also on rows that the key cannot read, and no answer of the server
# tells how many rows were changed. A check in this tool cannot close that, and an option
# cannot make the caller the owner of those rows. So this version sends no such change: with
# False here, each command of the kind 'each' runs only with --dry-run. No argument and no
# variable of the environment changes this value. Set it to True in the source only for a
# server whose statements change exactly the one alert of the handler, in its scope, and that
# was reviewed for that.
EXACT_WRITES = False
NO_WRITES = ("Nothing was changed, and no request was sent. This version of the tool does not change or delete "
             "an alert that is there: the server finds the alert for such a change with 'the id is, or starts "
             "with, the text', so one request can change more alerts than the selected one, and the tool cannot "
             "see or prevent that. No option enables it. Use --dry-run to see the selection.")
SEND_FIELDS = ("resource", "event", "environment", "severity", "group", "value", "text", "origin", "type",
               "customer")


class Shown(Exception):
    """The help or the version was requested. It is given as JSON, as each other answer."""

    def __init__(self, **answer):
        super().__init__()
        self.answer = answer


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise Failure("usage", message)

    def exit(self, status=0, message=None):
        raise Failure("usage", (message or "The arguments stop the command.").strip())

    def print_help(self, file=None):
        raise Shown(help=self.format_help())


class Version(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        raise Shown(version=__version__)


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
    parser.add_argument("--version", action=Version, nargs=0, help="The version, as JSON.")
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
            if spec.get("paged", True):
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
            sub.add_argument("--filter", "-f", action="append", metavar="KEY=VALUE", help=WRITE_FILTER_HELP)
            sub.add_argument("--expect-id", action="append", metavar="ID",
                             help="With --filter: a full id that the selection must have. Give each expected id. "
                                  "When the selection is not exactly this set, nothing is changed.")
            sub.add_argument("--max-changes", type=int, default=DEFAULT_MAX_CHANGES,
                             help="Refuse, and change nothing, when more alerts are selected "
                                  f"(default {DEFAULT_MAX_CHANGES}).")
            sub.add_argument("--dry-run", action="store_true",
                             help="Show the selected alerts; change nothing. In this version a command that "
                                  "changes an alert that is there works only with this option.")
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
                  "error {kind, http, message}. For a command that changes data, the exit code and the HTTP "
                  "status do not tell if the change was made. The error of a request that was sent has "
                  "outcome 'unknown', also for 401, 403 and 404: read the data before you send the request "
                  "again. See 'changes_of_alerts' for the commands that change an alert that is there.",
        "changes_of_alerts": {
            "enabled": EXACT_WRITES, "dry_run_works": True,
            "commands": [spec["name"] for spec in COMMANDS if spec["kind"] == "each"],
            "cause": "The change statements of the server find an alert by the start of its id, so one "
                     "request can change more than the selected alert. With enabled false, these commands "
                     "run only with --dry-run, and no option changes that."},
        "exit_codes": EXIT,
        "global_arguments": arguments(parser)[:2],
        "commands": [{"name": name, "help": sub.description,
                      "changes_data": bool(by_name.get(name, {}).get("changes")),
                      "dry_run_only": by_name.get(name, {}).get("kind") == "each" and not EXACT_WRITES,
                      "method": by_name.get(name, {}).get("method"), "path": by_name.get(name, {}).get("path"),
                      "arguments": arguments(sub)} for name, sub in subs.items()],
    }


def read_key(env):
    """The key from the variable or, when that has no text, from the file. The two sources
    have the same check (core.clean_key)."""
    key = clean_key(env.get(ENV_KEY))
    if key is None and env.get(ENV_KEY_FILE):
        try:
            with open(env[ENV_KEY_FILE], encoding="utf-8") as handle:
                text = handle.read()
        except (OSError, ValueError) as error:
            raise Failure("usage", f"The key file cannot be read: {type(error).__name__}") from None
        key = clean_key(text)
        if key is None:
            raise Failure("usage", "The key file is empty.")
    return key


def base_name(name):
    """The name as the server compares it: without '!' and without the part after a '.'."""
    return name.replace("!", "").split(".")[0]


def filters_of(args, for_change=False):
    query = pairs(getattr(args, "filter", None), "A filter")
    bad = sorted({name for name, _ in query if base_name(name) in NOT_A_FILTER})
    if bad:
        raise Failure("usage", "Not a filter: " + ", ".join(bad) + ". Use --query, --limit and --page-size.")
    if for_change:
        seen = set()
        for name, value in query:
            plain = name[:-1] if name.endswith("!") else name
            if not (plain in WRITE_FILTERS or name in WRITE_FILTERS_NO_NOT or ATTRIBUTE_FILTER.fullmatch(name)):
                raise Failure("usage", f"'{name}' does not select alerts for a change. Nothing was changed. "
                              + WRITE_FILTER_HELP)
            if not value.strip():
                raise Failure("usage", f"The filter '{name}' has no value. Nothing was changed.")
            if value.startswith("~"):
                raise Failure("usage", f"The filter '{name}' has a pattern ('~'). A change needs the exact "
                                       "value. Nothing was changed.")
            if name.startswith("attributes.") and name in seen:
                raise Failure("usage", f"'{name}' is there two times; the server uses only the first value. "
                                       "Nothing was changed.")
            seen.add(name)
    query_text = getattr(args, "query", None)
    if query_text is not None:
        if not query_text.strip():
            raise Failure("usage", "--query has no text.")
        query.append(("q", query_text))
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
    if args.limit < 1 or getattr(args, "page_size", 1) < 1:
        raise Failure("usage", "--limit and --page-size must be 1 or more.")
    if spec.get("paged", True):
        items, facts = client.pages(spec["path"], spec["key"], filters_of(args), limit=args.limit,
                                    page_size=args.page_size, has_more=spec.get("has_more", True))
    else:
        items, facts = client.whole(spec["path"], spec["key"], filters_of(args), limit=args.limit)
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
    try:
        status, answer = client.request("POST", spec["path"], body=body)
    except Failure as failure:  # The request was sent: the result is unknown for each status.
        failure.message += (" The alert can be stored. Read the alerts with this resource and event before "
                            "you send it again.")
        raise
    # 201 is a stored alert, and the answer must have its id. The server can also add a sent
    # alert to an alert that is there (a duplicate or a correlated event): the id is then the
    # id of that alert. 202 is an accepted alert that is, as a rule, not stored (for example
    # in a blackout); but a plugin that runs after the alert is stored can give the same
    # answer, so 'stored' is then null, not false.
    if status in (201, 202) and answer.get("status") != "ok":
        raise Failure("unexpected", f"HTTP {status} without the fields of this route. The alert can be stored.",
                      status, outcome="unknown")
    if status == 201 and not is_full_id(answer.get("id")):
        raise Failure("unexpected", "HTTP 201 without the id of the alert. The alert can be stored.", status,
                      outcome="unknown")
    if status not in (201, 202):
        raise Failure("unexpected", f"HTTP {status} is not an answer of this route. The alert can be stored.",
                      status, outcome="unknown")
    return {"dry_run": False, "http": status, "stored": True if status == 201 else None, "id": answer.get("id"),
            "message": answer.get("message"), "alert": answer.get("alert")}


def selected_ids(client, args):
    """The ids of the alerts that a change command will work on. Each refusal here is before
    the first change. Each id must be the id of exactly one alert that the server finds."""
    ids = list(dict.fromkeys(i.lower() for i in (args.id or [])))
    expected = sorted({i.lower() for i in (args.expect_id or [])})
    query = filters_of(args, for_change=True)
    if ids and query:
        raise Failure("usage", "Give --id or --filter, not the two.")
    if not ids and not query:
        raise Failure("usage", "Select the alerts: --id or --filter. An empty selection is refused.")
    if expected and not query:
        raise Failure("usage", "--expect-id is for a selection with --filter.")
    bad = [i for i in ids + expected if not is_full_id(i)]
    if bad:
        raise Failure("usage", "A change needs the full id (36 characters). Not full: " + ", ".join(bad))
    if args.max_changes < 1:
        raise Failure("usage", "--max-changes must be 1 or more.")
    too_many = Failure("usage", f"More than {args.max_changes} alerts are selected. Nothing was changed. "
                                "Make the selection smaller or increase --max-changes.")
    if len(ids) > args.max_changes:
        raise too_many
    if query:
        items, facts = client.pages("/alerts", "alerts", query, limit=args.max_changes + 1)
        totals = facts["totals"]
        if not totals or any(not isinstance(total, int) or isinstance(total, bool) for total in totals):
            raise Failure("unexpected", "The server gave no total for the selection. Nothing was changed.")
        if max(totals) > args.max_changes or len(items) > args.max_changes:  # the total of each page counts
            raise too_many
        ids = [item.get("id") if isinstance(item, dict) else None for item in items]
        if any(not is_full_id(i) for i in ids):
            raise Failure("unexpected", "The server gave an alert without a full id. Nothing was changed.")
        if (facts["truncated"] or facts["shrunk"] or len(set(totals)) != 1 or len(ids) != totals[0]
                or len(set(ids)) != len(ids)):
            raise Failure("unexpected", "The selection changed while it was read (the pages do not agree with "
                                        "the total, or an alert came two times). Nothing was changed. Try again.")
        if expected and sorted(ids) != expected:
            raise Failure("unexpected", "The selection is not the expected set of ids: "
                          f"{len(set(ids) - set(expected))} ids are not expected and "
                          f"{len(set(expected) - set(ids))} expected ids are not selected. Nothing was changed.")
    for alert_id in ids:
        try:
            client.exact_target(alert_id)
        except Failure as failure:
            failure.message += " Nothing was changed."
            raise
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


def read_after(client, spec, alert_id, note_id=None):
    """The second read. Gives facts for the entry, or raises a Failure."""
    if spec["method"] == "DELETE":
        rows, _, complete = client.rows_for(alert_id)
        if rows:
            raise Failure("unexpected", "The server still finds an alert for the id after the delete.", 200)
        if not complete:
            raise Failure("unexpected", "The read after the delete is not complete; it does not show that "
                                        "the alert is gone.", 200)
        return {"gone": True}
    if note_id is not None:
        _, answer = client.request("GET", f"/alert/{alert_id}/notes")
        notes = answer.get("notes")
        if not isinstance(notes, list):
            raise Failure("unexpected", "The answer has no list of notes.", 200)
        mine = [n for n in notes if isinstance(n, dict) and n.get("id") == note_id]
        if not mine:
            # The server gives a limited count of notes, so a note that is not in the list can
            # be stored. That is 'not confirmed' (null); it is not 'absent'.
            return {"note_confirmed": None}
        if parent_of(mine[0]) != alert_id:
            raise Failure("unexpected", "The note is on another alert than the selected one.", 200)
        return {"note_confirmed": True}
    return {"status_after": client.exact_target(alert_id).get("status")}


def parent_of(note):
    """The id of the alert that a note is on, from the answer of the server."""
    related = note.get("related")
    return related.get("alert") if isinstance(related, dict) else None


def change_one(client, spec, args, alert_id, body):
    """One change and its second read. A Failure here is before or in the change request."""
    client.exact_target(alert_id)  # Directly before the change: the server finds exactly this alert.
    status, answer = client.request(spec["method"], path_of(spec, alert_id=alert_id), body=body)
    if status == 202:
        # Accepted but stopped (the server found a forwarding loop). That can be after the
        # change was stored.
        raise Failure("rejected", str(answer.get("message") or "accepted, stopped"), 202, outcome="unknown")
    if status != spec.get("done", 200) or answer.get("status") != "ok":
        raise Failure("unexpected", f"HTTP {status} without the status and the fields of a done change on this "
                                    "route.", status, outcome="unknown")
    entry, note_id = {"id": alert_id, "http": status}, None
    if spec.get("body") == "note":
        note = answer.get("note")
        note_id = answer.get("id")
        if not isinstance(note_id, str) or not note_id or not isinstance(note, dict) or note.get("id") != note_id:
            raise Failure("unexpected", "HTTP 201 without the two equal ids of the new note. The note can be "
                                        "stored.", status, outcome="unknown")
        if parent_of(note) != alert_id:
            raise Failure("unexpected", "The answer does not say that the new note is on the selected alert. "
                                        "The note can be stored, also on another alert.", status,
                          outcome="unknown")
        entry["note_id"] = note_id
    if args.no_readback:
        return entry
    # The change is done. A failed second read is recorded in the entry; it does not move the
    # alert to 'failed', because a second try would do the change again.
    try:
        entry.update(read_after(client, spec, alert_id, note_id))
    except Failure as failure:
        entry["readback_error"] = failure.as_dict()
    except Exception as error:  # The change stays in the result.
        entry["readback_error"] = {"kind": "unexpected", "http": None,
                                   "message": f"Fault in the tool: {type(error).__name__}"}
    return entry


def look_again(client, alert_id):
    """For a change with an unknown result: what a read shows now. It is a help for the
    caller, not a result of the change. Gives None when the read fails. 'found' is null when
    the alert is not in the rows and the read is not complete: that does not show that the
    alert is absent."""
    try:
        rows, _, complete = client.rows_for(alert_id)
        mine = [row for row in rows if row.get("id") == alert_id]
        if mine:
            return {"found": True, "status": mine[0].get("status"), "complete": complete}
        return {"found": False if complete else None, "status": None, "complete": complete}
    except Exception:
        return None


def run_each(client, spec, args):
    if not args.dry_run and not EXACT_WRITES:
        raise Failure("usage", NO_WRITES)
    if spec.get("confirm") and not (args.yes or args.dry_run):
        raise Failure("usage", "A delete needs --yes (or --dry-run to see the selection).")
    ids = selected_ids(client, args)
    body = body_of(spec, args)
    result = {"dry_run": bool(args.dry_run), "selected": len(ids), "request": {"method": spec["method"],
              "path": spec["path"], "body": body}}
    if args.dry_run:
        return dict(result, would_change=ids)
    changed, failed, not_attempted = [], [], []
    for n, alert_id in enumerate(ids):
        stop = False
        try:
            changed.append(change_one(client, spec, args, alert_id, body))
        except Failure as failure:
            # A Failure without an outcome is from the check in this tool before the change
            # request: only that is 'not_done'.
            failed.append(dict(failure.as_dict(), id=alert_id, outcome=failure.outcome or "not_done"))
            if failed[-1]["outcome"] == "unknown" and not args.no_readback:
                failed[-1]["now"] = look_again(client, alert_id)
            stop = failure.kind == "network"  # The endpoint does not answer: do not go on.
        except Exception as error:  # The results up to here stay in the output.
            failed.append({"kind": "unexpected", "http": None, "id": alert_id, "outcome": "unknown",
                           "message": f"Fault in the tool: {type(error).__name__}"})
            stop = True
        if stop:
            not_attempted = ids[n + 1:]
            break
    unread = [entry["id"] for entry in changed if "readback_error" in entry]
    uncertain = [entry["id"] for entry in failed if entry["outcome"] == "unknown"]
    result.update(changed=changed, failed=failed, readback_failed=unread, uncertain=uncertain,
                  not_attempted=not_attempted)
    if failed:
        result["exit"] = "partial" if changed else failed[0]["kind"]
    elif unread:
        result["exit"] = "unexpected"
    if "exit" in result:
        result["exit_message"] = (
            f"Of {len(ids)} selected alerts: {len(changed)} changed, {len(failed) - len(uncertain)} not done, "
            f"{len(uncertain)} with an unknown result, {len(not_attempted)} not attempted; the second read "
            f"failed for {len(unread)} changed alerts. Read an alert again before you send its change again; "
            "an HTTP status does not tell if a change was stored.")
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
            kind, message = result.pop("exit", "ok"), result.pop("exit_message", None)
            answer = dict({"ok": kind == "ok", "command": command}, **result)
            if kind != "ok":
                answer["error"] = {"kind": kind, "http": None, "message": message}
        code = EXIT[answer["error"]["kind"]] if not answer["ok"] else EXIT["ok"]
    except Shown as shown:
        answer, code = dict({"ok": True, "command": command}, **shown.answer), EXIT["ok"]
    except Failure as failure:
        answer, code = {"ok": False, "command": command, "error": failure.as_dict()}, EXIT[failure.kind]
    except Exception as error:  # The output is JSON in each case. The text of the error can hold data.
        answer = {"ok": False, "command": command, "error": {
            "kind": "unexpected", "http": None, "message": f"Fault in the tool: {type(error).__name__}"}}
        code = EXIT["unexpected"]
    json.dump(answer, out, sort_keys=True)
    out.write("\n")
    return code
