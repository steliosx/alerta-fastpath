# fastpath-cli

A headless command-line client for Alerta and Alerta Fastpath. It is made for programs and
agents, not for a person at a terminal. It uses only the Python standard library.

- Standard output has exactly one JSON object for each call, also for an error.
- The exit code tells the kind of the result (table below).
- The tool never asks a question. A delete needs `--yes`.
- Each command that changes data has `--dry-run`.
- A list reads each page up to `--limit`, and `truncated` tells if the server has more.
- The API key comes from the environment or from a file. It is never an argument and it is in
  no output.

It uses the normal Alerta API, so it works with Alerta 9 and with Fastpath.

## Use

```
export FASTPATH_ENDPOINT=http://127.0.0.1:8080
export FASTPATH_KEY=...            # or FASTPATH_KEY_FILE=/path/to/file

python -m fastpath_cli schema                       # each command, its arguments, the exit codes
python -m fastpath_cli alerts -f status=open -f severity=major --limit 200
python -m fastpath_cli alert <full id>
python -m fastpath_cli ack --id <full id> --text "seen" --action-timeout 3600
python -m fastpath_cli close -f resource=web01 --dry-run
python -m fastpath_cli note --id <full id> --text "restarted the service"
```

Run it from this folder, or install the folder (`pip install .`) to get the command
`fastpath-cli`.

## Commands in this version

Reads: `config`, `status`, `alert`, `notes`, `count`, `top`, `alerts`, `history`,
`environments`, `services`, `groups`, `tags`, `heartbeats`, `blackouts`.

Changes: `send`, `ack`, `unack`, `shelve`, `unshelve`, `close`, `action`, `note`, `tag`,
`untag`, `delete`.

`fastpath_cli/routes.py` has the table of the commands, and a list of each route of the
server that has no command yet, with the cause. A test compares the two with the routes in
the server source.

## Rules for a change

- Select the alerts with `--id` (one or more) or with `--filter` / `--query`. An empty
  selection is refused.
- `--id` must be the full id. The server also accepts the start of an id and then gives any
  alert that matches; this tool does not use that for a change.
- When more than `--max-changes` alerts are selected (default 100), the tool changes nothing.
- The tool sends one request for each alert. The result names each changed alert and each
  failed alert. After a change it reads the alert again and gives `status_after`
  (`--no-readback` stops that).
- When the change is done but the second read fails, the alert stays in `changed` with a
  `readback_error`, and the exit code is 10. Do not send that change again without a check.
- The server ignores some names in a filter (`limit`, `page`, `page-size` and others) and then
  gives each alert. The tool refuses those names, and a name such as `sort-by` alone is not a
  selection.
- A redirect is not followed, so the key goes only to the endpoint that you gave.
- A read is tried a second time after a network error or a 502, 503 or 504. A change is sent
  one time only.

## Exit codes

| Code | Kind | Meaning |
|---|---|---|
| 0 | ok | The command did its work. |
| 2 | usage | Wrong arguments, no endpoint, an empty or too large selection. Nothing was changed. |
| 3 | unauthorized | The key is missing or wrong (HTTP 401). |
| 4 | forbidden | The key does not have the scope (HTTP 403). |
| 5 | not_found | No such alert or route (HTTP 404). |
| 6 | rejected | The server refused the request (another HTTP 4xx). |
| 7 | server | The server failed (HTTP 5xx). |
| 8 | network | No answer from the endpoint. |
| 9 | partial | Some of the selected alerts changed and some failed. |
| 10 | unexpected | The answer was not what the API promises. |

## Limits

- Bulk routes of the server (`/_bulk/...`) are not used; they need a task queue on the server.
- A list can change while the tool reads its pages. An alert can then be in two pages or in none.
- Users, keys, customers, groups, permissions, blackout changes and housekeeping have no
  command yet.
- No login flow: use an API key.

## Tests

- Offline: `python3 -B -m unittest discover -s tests` (from this folder). The tests use a
  small server on the loopback interface; they are not proof against a real server.
- Live, only on a lab that you can throw away:
  `python -B live_check.py --disposable-lab`. It creates three alerts with a unique
  `lab_cli_` name, checks each command, and deletes only those alerts.
