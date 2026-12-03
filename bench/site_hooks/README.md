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

## Hosted result

**The two installed application wheels preserved the same 28 ordered Python hook calls, seven write-audit events and final database state across 13 shared HTTP operations.** The fixture ran on standard Ubuntu 24.04 with CPython 3.12.16, PostgreSQL 16.16 and Gunicorn 27.0.1. It used the same site wheel in both arms (SHA-256 `73a601dce70ad5e3a0d697524da21c6e45725a1b9eba2eb3856308afadc68874`). The application wheel hashes differ and are recorded in the raw reports. The initial hosted attempt stopped while preparing the PostgreSQL driver. The successful run installed the pinned build tools first. [Successful hosted run](https://github.com/steliosx/alerta-fastpath/actions/runs/47043298028) · [Exact hosted fixture](https://github.com/steliosx/alerta-fastpath/tree/e78552dd97e7ef786304011d303fa0ffd3816f27/bench/site_hooks)

The ordinary action API preserved custom metadata and stored one ACK history entry with the actor and text produced by both take-action and status-change hooks. Both post-action hooks then ran, and the independent SQL observer saw the committed ACK. Three duplicate messages advanced the same alert's duplicate count to three. The other customer's same-resource alert stayed open with its original history. The subsequent explicit status update committed the custom closing text, and the desk's readback matched PostgreSQL.

| Candidate replay-safe ACK configuration | First request | Same intent again | SQL result |
| --- | ---: | ---: | --- |
| Two custom plugins only | 409 | 409 | Alert and history identical before and after |
| Custom write-audit receiver only | 409 | 409 | Alert and history identical before and after |
| Empty plugin registry and no write-audit receiver | 200 | 200 | One ACK history entry and one receipt |

For a site that depends on these hooks or audit receivers, use the normal `/alert/<id>/action` route. The protected route returns an explicit refusal. A client choosing the ordinary action API retains its existing retry semantics. The fixture evaluates functional compatibility and recorded state. It does not measure the latency of any production plugin. [Machine comparison](../results/2026-12-03-installed-site-hooks-comparison.json) · [Control traces and SQL results](../results/2026-12-03-installed-site-hooks-control.json) · [Candidate traces and SQL results](../results/2026-12-03-installed-site-hooks-candidate.json)

## Repeat or adapt

Use a disposable Linux x86-64 machine, CPython 3.12, Git with both commit objects, the PostgreSQL server tools on PATH, PostgreSQL build headers for the pinned Python driver if needed, and a non-root account. The script builds from the exact Git archives, installs each wheel in a separate temporary environment and starts a private Unix-socket PostgreSQL cluster for each arm. It prints no API keys. Provide a new directory for the public-safe synthetic evidence.

```sh
bash bench/site_hooks/run.sh /tmp/fastpath-site-hook-report
python bench/site_hooks/compare.py /tmp/fastpath-site-hook-report/control.json \
  /tmp/fastpath-site-hook-report/candidate.json
```

To qualify a real installation, build the site's actual plugin wheel against its dependency metadata and reproduce its plugin order, configured routing, signal receivers and authentication scopes against disposable copies. Replace these synthetic observations with assertions for the site's committed writes, rejection behavior, tenant boundaries and external delivery semantics. Time each site's hooks under realistic load and outages before setting shift latency budgets. The synthetic hooks exercise one registry and one PostgreSQL configuration. Legacy senders, live webhook delivery, arbitrary third-party dependencies and production failover require their own evidence. [Wheel namespace and plugin dependencies](../../docs/provenance.md) · [Replay-safe operator ACK requirements](../../docs/operator-console.md)
