# Operator queue

Use `GET /alerts/queue?status=open&page-size=25` to render the first screen. The endpoint requires the same alert-read scope and applies the signed-in user's customer visibility. Each result includes ID, resource, event, environment, severity, status, service, customer, duplicate count, last receipt time and update time. Fetch `/alert/<id>` when the operator opens the full alert.

Use exact `resource`, `event`, `environment`, `severity`, `status` or `service` parameters for picker selections. Repeat one parameter to match any listed value and combine different parameters to narrow the result. For example, `?environment=Production&severity=major&severity=critical` matches either severity in Production. The `q` and `q.df` parameters retain the existing query language.

For a pasted receipt use `?receipt-id=<last-receive-id>`. Use `?id-prefix=<prefix>` to search the original ID and most recent receipt ID case-insensitively. Prefix text is literal. Customer scope applies to both forms.

## Pagination and totals

Rows sort by most recent receipt, then descending ID to break ties. Follow the returned `nextCursor` with the same filters and credentials when `more` is true. Pages support 1 to 100 alerts and default to 25. Each signed cursor expires after eight hours and binds the caller, visible customers, search and receipt-time cutoff. Configure the same strong application secret on all workers and sites serving a queue.

The `asOf` timestamp excludes later receipts throughout a page sequence. Earlier rows can still disappear when re-received, deleted or changed to a different status. Restart from page one to see current state. Request `/alerts/queue/count` with the same filters and `as-of=<asOf>` when a total or severity/status chart is needed. The count and page are separate reads of current rows.

## Reproduce the index trial

Run `.venv/bin/python bench/queue_index_trial.py --disposable-local --rows 100000 --samples 8` in the Git checkout with the project dependencies, PostgreSQL utilities and PgBouncer available. The harness creates a private socket-only cluster. It compares legacy and queue reads on four copies of the same fixture, verifies ordered IDs and customer, and reports raw samples, response sizes, SQL plans, index bytes and WAL for 256 changed rows after a checkpoint. No candidate index is installed on the application database. Changing tenant cardinalities, open-alert fraction, receipt/prefix frequency, storage and write traffic can change which indexes are worth keeping.
