# fastpath-cli

A headless command-line client for Alerta and Alerta Fastpath. It is made for programs and
agents, not for a person at a terminal. It uses only the Python standard library.

- Standard output has exactly one JSON object for each call, also for an error and for
  `--help` and `--version`.
- The exit code tells the kind of the result (table below).
- The tool never asks a question. A delete needs `--yes`.
- Each command that changes data has `--dry-run`.
- A list reads each page up to `--limit`, and `truncated` tells if the server has more.
  `totals` has the total of each page, and `shrunk` is true when a page was gone during the
  read; the list is complete only when it is not cut, not shrunk, and each total is the count.
- The API key comes from the environment or from a file. It is never an argument and it is in
  no output. Spaces at its ends are removed; a key with a space or a control character in it
  is refused. The text of the server for a refused key is not shown, because the server puts
  the key into it.

It uses the normal Alerta API, so it works with Alerta 9 and with Fastpath.

## Use

```
export FASTPATH_ENDPOINT=http://127.0.0.1:8080
export FASTPATH_KEY=...            # or FASTPATH_KEY_FILE=/path/to/file

python -m fastpath_cli schema                       # each command, its arguments, the exit codes
python -m fastpath_cli alerts -f status=open -f severity=major --limit 200
python -m fastpath_cli alert <full id>
python -m fastpath_cli close -f resource=web01 --dry-run
python -m fastpath_cli ack --id <full id> --text "seen" --dry-run
python -m fastpath_cli send --resource web01 --event down --severity major --environment Production
```

Run it from this folder, or install the folder (`pip install .`) to get the command
`fastpath-cli`.

## Commands in this version

Reads: `config`, `status`, `alert`, `notes`, `count`, `top`, `alerts`, `history`,
`environments`, `services`, `groups`, `tags`, `heartbeats`, `blackouts`.

Sends an alert: `send`.

Changes of an alert that is there: `ack`, `unack`, `shelve`, `unshelve`, `close`, `action`,
`note`, `tag`, `untag`, `delete`. **In this version they work only with `--dry-run`** (see
the next section).

`fastpath_cli/routes.py` has the table of the commands, and a list of each route of the
server that has no command yet, with the cause. A test compares the two with the routes in
the server source.

## This version sends no change of an alert that is there

`ack`, `unack`, `shelve`, `unshelve`, `close`, `action`, `note`, `tag`, `untag` and `delete`
without `--dry-run` give a usage error (exit code 2), and the tool sends no request. No
option and no variable of the environment enables them.

The cause is in the server. Its statements that change or delete one alert find the alert
with "the id is the text, or the id starts with the text". An alert id is a text, so a
second alert whose id starts with the full id of the first one gets the same change. That
second alert can be one that the key cannot read, and the answer of the server does not tell
how many alerts it changed. A check in this tool cannot close that, and an option cannot
make the caller the owner of those alerts. The correction is in the server: a change
statement with the exact id of the alert that the handler found, in the scope of the key,
that changes one row at most. For such a server, the switch `EXACT_WRITES` in
`fastpath_cli/cli.py` enables these commands; it is `False`, and it is only in the source.

`fastpath-cli schema` says the same for a program: `changes_of_alerts.enabled` is false, and
each of these commands has `dry_run_only: true`.

A dry run reads the selection, does each check of the next section and shows the request
that the tool would send.

`send` works. The server finds the alert for a sent alert by the environment, the resource and
the event, not by an id. One case is open: when a plugin of the server changes the alert after
it was received, the server writes the tags and the attributes with the same start-of-id
statement (`update_tags`, `update_attributes`), with the full id of the alert that it stored.

## Rules for a change

These rules are for a dry run today, and for the change itself on a server that has the
correction. Each refusal in this list comes before the first change.

- Select the alerts with `--id` (one or more) or with `--filter`. An empty selection is
  refused. `--query` does not select alerts for a change: the parser of the server can accept
  the start of a query text and ignore the rest.
- `--id` must be the full id of the alert. The start of an id and the id of the last receipt
  of a duplicate are refused, so one alert cannot get a change two times under two ids.
- A filter for a change can use only these names: `resource`, `event`, `environment`,
  `severity`, `status`, `group`, `value`, `text`, `origin`, `customer` (each also with `!` at
  the end), `service`, and `attributes.KEY` (one time for each key). Each filter needs a value,
  and the value is compared as it is: a value that starts with `~` (a pattern) is refused.
  Not in the list, with the cause:
  - `limit`, `page`, `sort-by` and more, also in the forms `limit!` or `page.x`: the server
    ignores them, and then each alert is selected;
  - `id`, `from-date`, `to-date`: the server reads them apart from the filters, and an empty
    or wrong value selects each alert;
  - `tag`, `type`, `service!`: the PostgreSQL backend compares them with a wrong type or a
    wrong column today.
  For a read, the names of the paging and of the key are refused and the other names go to
  the server.
- `--expect-id` (with `--filter`, one for each id): the selection must be exactly this set of
  ids, or nothing is changed. Use it to do a change that you saw in a dry run: the two
  selections are then compared in the one call that does the change.
- When more than `--max-changes` alerts are selected (default 100), the tool changes nothing.
  It uses the total of each page that it reads and the ids of the pages. When they do not
  agree (two pages give two totals, a page was gone, an alert came two times, the count is
  not the total), the tool changes nothing.
- The tool sends one request for each alert, one time. The result has these lists:
  `changed` (done), `failed`, `uncertain`, `not_attempted` (the tool stopped before them,
  after a network failure) and `readback_failed`.
- Each entry in `failed` has an `outcome`. `not_done` is only a refusal in this tool, before
  the request was sent (for example: the server does not find exactly one alert for the id).
  `unknown` is each failure of a request that was sent, for each HTTP status, also 401, 403
  and 404: the server runs plugins after it stored a change, and a plugin can stop the
  request with its own status. The answer is then the same as for a refusal before the
  change. `kind` and `http` still tell what the server said. An entry with an unknown outcome
  has `now`: what a read shows after the failure (`found`, `status`, `complete`). `found` is
  `null` when the alert is not in the rows and the read is not complete. It is a help for
  you, not a result.
- After a change the tool reads again (`--no-readback` stops that): the status of the alert
  (`status_after`); for a note, that the notes of the alert have the new note with its id and
  with this alert as its parent (`note_confirmed: true`); for a delete, that a complete read
  finds no alert for the id (`gone`). The server gives a limited count of notes, so a note
  that is not in the list is `note_confirmed: null` (not confirmed), not an error. When that
  read fails, the alert stays in `changed` with a `readback_error`, and the exit code is 10.
- A note is a row of its own on the server. A delete of an alert does not delete its notes.
- Read an alert again before you send a change again for an id in `uncertain` or
  `readback_failed`.
- `send`: HTTP 201 is a stored alert and must have an id (`stored: true`). The server can add
  the sent alert to an alert that is there (a duplicate or a correlated event); the id is then
  the id of that alert. HTTP 202 is, as a rule, an alert that was not stored (a blackout),
  but a plugin can give it after the alert was stored, so `stored` is then `null`. A send
  that was sent and failed has `error.outcome: unknown`, for each HTTP status: read the alerts
  with this resource and event before you send it again.
- A redirect is not followed, so the key goes only to the endpoint that you gave.
- A read is tried a second time after a network error or a 502, 503 or 504. A change is sent
  one time only.

## Exit codes

| Code | Kind | Meaning |
|---|---|---|
| 0 | ok | The command did its work. |
| 2 | usage | Wrong arguments, no endpoint, an empty or too large selection, or a change of an alert without `--dry-run`. Nothing was changed. |
| 3 | unauthorized | The key is missing or wrong (HTTP 401). |
| 4 | forbidden | The key does not have the scope (HTTP 403). |
| 5 | not_found | No such alert or route (HTTP 404). |
| 6 | rejected | The server refused the request (another HTTP 4xx). |
| 7 | server | The server failed (HTTP 5xx). |
| 8 | network | No answer from the endpoint. |
| 9 | partial | Some of the selected alerts changed and some failed. |
| 10 | unexpected | The answer was not what the API promises. |

For a command that changes data, the exit code does not tell if the change was made. A code
3, 4, 5, 6 or 7 can come after the server stored the change. Read `outcome` (in `error` for `send`,
in each entry of `failed` for the other commands) before you send a change again.

## Limits

- Bulk routes of the server (`/_bulk/...`) are not used; they need a task queue on the server.
- A list can change while the tool reads its pages. An alert can then be in two pages or in
  none. A change command refuses such a selection; a read command gives what it got.
- `services`, `groups` and `tags` come from the server in one answer; they have no page size.
- `history` has no total from the server. The tool reads one entry more than `--limit` to
  know if the list is cut.
- The tag filter (`tag=`) of the PostgreSQL backend does not do a membership test for one tag
  today. That is a fault of the server, not of this tool; `live_check.py` records what the
  server does. A selection by `resource` does not have this problem.
- Users, keys, customers, groups, permissions, blackout changes and housekeeping have no
  command yet.
- No login flow: use an API key.

## Tests

- Offline: `python3 -B -m unittest discover -s tests` (from this folder). The tests use a
  small server on the loopback interface; they are not proof against a real server.
- Live, only on a lab that you can throw away, with a database that has no other data:
  `python -B live_check.py --disposable-lab`. It first reads that its three random
  `lab_cli_` names are free, sends three alerts, accepts an id as its own only after a read
  (the alert must have its own id as the id of the last receipt), checks that each change of
  an alert is refused and that the three alerts stay the same, and reads at the end that the
  list of the three names is complete and has exactly those alerts. It changes no alert,
  makes no note and deletes nothing, so **the three alerts stay on the lab**. They have a
  timeout of one hour; the server sets them to `expired`, and later deletes them, only when
  its housekeeping route runs. The start of the file has the full rules
  and the scopes of the key. The offline tests run this script against the loopback server;
  that shows that the script runs, not that the tool works with a real server.
