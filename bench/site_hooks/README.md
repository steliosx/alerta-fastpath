# Qualify a site's Python hooks on installed Fastpath wheels

This trial exercises two installed `alerta.plugins` entry points using a real Gunicorn worker, authenticated HTTP and PostgreSQL. The control is Fastpath `42625dcc389fb3f2317c581fb617b6d44b6123ce`, the parent of the unchanged-action-metadata experiment. The candidate is integration `b8bd741adaecc9a5a2874ee0d7c83933a8f73173`. Both use the PostgreSQL production factory and the same site plugin wheel. The application, plugin and worker start outside both source trees. The driver cross-checks each wheel digest against pip's installation record.

The fixture models a desk that enriches alert metadata and changes operator text. Two hooks run in a declared order. The second verifies the first hook's changes. A site write-audit receiver opens an independent PostgreSQL connection to check what is committed when the signal fires. A synthetic API key for each customer has only `read:alerts` and `write:alerts` scopes.

| Operation | Proof |
| --- | --- |
| Initial receive and three duplicates | Stable canonical alert ID, distinct latest receipt per submission, exact duplicate count, configured enrichment and post-receive attributes in PostgreSQL. |
| Normal ACK | Both plugins run in order at each of `take_action`, `status_change` and `post_action`. The second post-action hook reads the committed ACK from another connection. HTTP and SQL agree on the final metadata. SQL history includes a single ACK with the customized text and the scoped actor. |
| Explicit status update | Both status-change hooks run before the final write-audit event. The customized closing text appears in history and the subsequent authenticated GET matches SQL. |
| Tenant boundary | Two tenants use the same alert identity fields. Foreign reads and mutations fail before any site hook or write audit runs, and the other customer's row and complete history match their saved state. |
| Optimization with external code | With the metadata optimization enabled and a single tag, the candidate declines the built-in-only snapshot and performs the site-defined writes. The experimental replay-safe ACK refuses the custom-only and audit-only configurations. The ordinary ACK API runs both hooks when explicitly called by the test. A separate built-in control confirms a repeated intent commits once. |

## Repeat or adapt

Use a disposable Linux x86-64 machine, CPython 3.12, Git with both commit objects, the PostgreSQL server tools on PATH, PostgreSQL build headers for the pinned Python driver if needed, and a non-root account. The script builds from the exact Git archives, installs each wheel in a separate temporary environment and starts a private Unix-socket PostgreSQL cluster for each arm. It prints no API keys. Provide a new directory for the public-safe synthetic evidence.

```sh
bash bench/site_hooks/run.sh /tmp/fastpath-site-hook-report
python bench/site_hooks/compare.py /tmp/fastpath-site-hook-report/control.json \
  /tmp/fastpath-site-hook-report/candidate.json
```

To qualify a real installation, build the site's actual plugin wheel against its dependency metadata and reproduce its plugin order, configured routing, signal receivers and authentication scopes against disposable copies. Replace these synthetic observations with assertions for the site's committed writes, rejection behavior, tenant boundaries and external delivery semantics. Time each site's hooks under realistic load and outages before setting shift latency budgets. The synthetic hooks exercise one registry and one PostgreSQL configuration. Legacy senders, live webhook delivery, arbitrary third-party dependencies and production failover require their own evidence. [Wheel namespace and plugin dependencies](../../docs/provenance.md) · [Replay-safe operator ACK requirements](../../docs/operator-console.md)
