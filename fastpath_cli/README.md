# fastpath-cli

A headless command-line client for Alerta and Alerta Fastpath. It is made for programs and
agents, not for a person at a terminal. It uses only the Python standard library.

- Standard output has exactly one JSON object for each call, also for an error and for
  `--help` and `--version`.
- The exit code tells the kind of the result (table below).
- The tool never asks a question. A delete needs `--yes`.
- Each command that changes data has `--dry-run`.
- A list reads each page up to `--limit`, and `truncated` tells if the server has more.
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

Each refusal in this list comes before the first change.

- Select the alerts with `--id` (one or more) or with `--filter` / `--query`. An empty
  selection is refused.
- `--id` must be the full id of the alert. The tool reads each id first. The server also
  accepts the start of an id, and the id of the last receipt of a duplicate, and then gives
  the alert that matches; the tool refuses those, so one alert cannot get a change two times
  under two ids.
- A filter for a change can use only these names: `resource`, `event`, `environment`,
  `severity`, `status`, `service`, `group`, `value`, `text`, `tag`, `origin`, `type`,
  `customer` (each also with `!` at the end) and `attributes.KEY`. Each filter needs a value.
  The server ignores other names (`limit`, `page`, `sort-by` and more, also in the forms
  `limit!` or `page.x`) and reads `id`, `from-date` and `to-date` apart from the filters; an
  ignored name or an empty `id` selects each alert. For a read, the names of the paging and
  of the key are refused and the other names go to the server.
- When more than `--max-changes` alerts are selected (default 100), the tool changes nothing.
  It uses the total of the server and the ids of the pages. When they do not agree (a page was
  gone, an alert came two times, the count is not the total), the tool changes nothing.
- The tool sends one request for each alert, one time. The result has these lists:
  `changed` (done), `failed` (each with `outcome`: `not_done` when the server refused it,
  `unknown` when the request was sent and the answer does not tell), `uncertain` (the ids
  with an unknown outcome), `not_attempted` (the tool stopped before them, after a network
  failure) and `readback_failed`.
- After a change the tool reads the alert again and gives `status_after` (`--no-readback`
  stops that). When that read fails, the alert stays in `changed` with a `readback_error`,
  and the exit code is 10.
- Read an alert again before you send a change again for an id in `uncertain` or
  `readback_failed`. A failed `send` has `error.outcome` in the same way.
- `send`: HTTP 201 is a stored alert and must have an id. The server can add the sent alert
  to an alert that is there (a duplicate or a correlated event); the id is then the id of that
  alert. HTTP 202 is accepted and not stored.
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
- A list can change while the tool reads its pages. An alert can then be in two pages or in
  none. A change command refuses such a selection; a read command gives what it got.
- `services`, `groups` and `tags` come from the server in one answer; they have no page size.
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
  `lab_cli_` names are free, sends three alerts, accepts an id as its own only after a read,
  changes only those ids, and deletes only those ids. The start of the file has the full rules
  and the scopes of the key. The offline tests run this script against the loopback server;
  that shows that the script runs, not that the tool works with a real server.
