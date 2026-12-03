# Qualifying consistent first pages in the integrated desk pilot

The selected Fastpath wheel passed the first-page correctness checks with PostgreSQL 16.16. Enabling both `FASTPATH_CONSISTENT_FIRST_PAGE` and `FASTPATH_PAIRED_COUNTS` preserved complete static HTTP responses and tenant visibility in the fixtures. The main difference for an operator was visible during a concurrent change. Counts and rows in an eligible request describe the same committed database snapshot. An alert transferred to another tenant can therefore appear in an already-started response. Subsequent requests enforce its new ownership. [Hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47085054146)

## What PostgreSQL executed

A 1,000-alert fixture exercised the same 13 request shapes with an east, west and empty tenant scope. Each configuration served all 39 cases. The runner compared ordered IDs, both complete count distributions, explicit raw data and history against PostgreSQL, then compared the full JSON across configurations. For an empty page it checked the presence of the request-time timestamp and excluded that single changing value from the hash. The counts below come from resetting and reading `pg_stat_statements` around each authenticated HTTP request. They cover the list and count queries. Authentication and application settings can issue additional SQL. [Per-request results](2026-12-03-first-page-pilot/page.json)

| Worker configuration | Combined page and count calls | Separate count calls | Separate page calls |
| --- | ---: | ---: | ---: |
| Installed defaults | 0 | 39 ordinary | 39 |
| Paired counts only | 0 | 39 paired | 39 |
| Consistent first page only | 18 ordinary | 21 ordinary | 21 |
| Both options | 18 paired | 21 paired | 21 |

The combined query served receipt-time and receipt-time/resource sorts, selective and empty results, and requests for either raw data or history. The original two-query path served an unspecified sort, resource, severity and reversed time sorts, page two, page size 101, and requests for raw data and history together. The no-sort, alternate-sort and projection tests used a selective resource, giving the assertions deterministic ordering. [Request definitions and SQL classification](../qualify_first_page_pilot.py)

## Changes during a read

The fixture paused a marked request after PostgreSQL returned its count or combined page. A second connection committed an open-to-closed transition or a transfer from east to west before HTTP response construction. With the combined query, the in-flight east response contained one open east alert, counted it once and reported a total of one. With separate reads it contained zero alerts, still counted one in the status distribution and reported a total of zero. Both behaviors were observed with paired counts enabled and disabled.

After either commit, a new east open-list request returned zero rows and empty counts. The new owner could read the transferred alert. East's point lookup for that alert returned 404. After closure, east could read the closed alert and west's point lookup returned 404. These cases establish statement-snapshot visibility for this HTTP contract. An installation requiring revocation of already-running responses needs a separate policy. [Mutation observations](2026-12-03-first-page-pilot/page.json)

## Existing clients, receivers and site plugins

The original 10,000-alert desk qualification exercised unrestricted, shared, large, small and empty desks before and after mutations. It compared defaults, the selected options before index installation, the options after each filtered index was installed, and the options disabled with the indexes present.

- All five configurations agreed on results for 300 original list/count requests and 130 filtered page requests. Changed customers and statuses, deleted rows and timestamps past the cursor cutoff were reconciled. A changed principal or filter returned 400 when reusing a cursor. With the full set of compatible indexes and options on, PostgreSQL recorded one joint queue query and 21 filtered-equality queries. [Five-profile observations](2026-12-03-first-page-pilot/desk.json)
- In the three enabled configurations, 90 lists took the combined paired path and 90 count-only requests took the standalone paired path. Before-and-after count signatures matched across all configurations. The essential senders issued 120 distinct, SQL-verified receipts across those five independent fixture clones. [Five-profile observations](2026-12-03-first-page-pilot/desk.json)
- The synthetic Zabbix and generic Veeam-mapped receiver suite reconciled accepted, invalid, partial, replayed and tenant-specific input against the database. Its independent HTTPS sink received 105 unique notifications on four verified TLS connections, all for the configured tenant. [Receiver observations](2026-12-03-first-page-pilot/page.json)
- A separate installed Python plugin handed work from its synchronous `post_receive` callback to a background consumer. The test released that consumer only after the initial or duplicate POST returned 201. Each consumer used its own database connection and found the matching committed parent, tenant, immutable receipt and duplicate count. The foreign point read returned 404. This tests a site-managed handoff in a live worker. Coroutine plugins, durable delivery and worker failure recovery require their own fixtures. [Site hook](../site_deferred_probe/site_deferred_probe.py)

## Provenance and replay

Fastpath revision `8a3dc6ee93218a8cb7a207516fdb227d637d58c6` had application tree `fdf5ea119868a83f0c07c661016be750a0868ad8`. The two independent builds produced the same wheel SHA-256, `a676bb433b4457a6cbc59188743ff2b451abb158f4e2f2bbb7f8aa5c4f23e081`. The WSGI worker reported the installed wheel hash, live flag values, and matching Git source hashes for the view, alert model, PostgreSQL backend and hook dispatch module. It verified the class of the actual installed plugin. The separately built plugin wheel SHA-256 was `83ce766cb7b91dd84e89343707ea667af176484cdf002a222ae3888b9377719a`. [Worker probe](../first_page_qualification_worker.py)

The hosted job ran the general suite on the exact source archive with 132 passing and nine skipped, followed by the repository's PostgreSQL parser tests and the opt-in installed-wheel smoke against the disposable PostgreSQL 18.6 service. The dedicated HTTP qualification and integrated desk fixtures ran on PostgreSQL 16.16 with Python 3.12. The first rehearsal exposed a synthetic plugin that raised during Zabbix recovery. Its corrected status hook returns normally and the entire workflow passed on a fresh runner. No performance estimate follows from this contract qualification. [Completed workflow](https://github.com/steliosx/alerta-fastpath/actions/runs/47085054146) [Rehearsal](https://github.com/steliosx/alerta-fastpath/actions/runs/47084531600)

The completed workflow used harness `6d1505ac8ee0582414c3b9af31358ff0896df1b6`. Run the commands below from this evidence branch with the locked virtual environment active, a non-root account, PostgreSQL server tools with `pg_stat_statements` available, and PgBouncer on PATH for the disposable fixture setup. The qualification uses private Gunicorn listeners and temporary local databases. [Recorded workflow](https://github.com/steliosx/alerta-fastpath/blob/6d1505ac8ee0582414c3b9af31358ff0896df1b6/.github/workflows/check.yml)

```sh
export SOURCE_DATE_EPOCH=1796256000
python -I bench/qualify_first_page_pilot.py --disposable-local > /tmp/first-page.json
python -I bench/qualify_desk_pilot.py --disposable-local --rows 10000 \
  --application 8a3dc6ee93218a8cb7a207516fdb227d637d58c6 \
  --consistent-first-page > /tmp/desk-pilot.json
python -I bench/summarize_first_page_pilot.py /tmp/first-page.json /tmp/desk-pilot.json
```

To recheck the saved observations without starting services, pass the two checked-in JSON files to the same reducer. Their SHA-256 values are `7946b5fad8f1bb2fdd9b10ebade7037a125d9836a8294d819942726985bbb3a6` (page) and `df1ca96ef0143527aae1beab18b224176df75cd09c0c2e3d4dc376855bfa23c9` (desk). [Reducer](../summarize_first_page_pilot.py)
