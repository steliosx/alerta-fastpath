# Run a Fastpath API worker

The supported HTTP entry point is `alerta.fastpath:create_app()` under Gunicorn. Install from the repository root on x86_64 Linux with glibc 2.34 or newer, CPython 3.12, a C compiler, Python development headers, and the PostgreSQL client development files (`pg_config` and libpq).

```bash
python3.12 -m venv .venv
source .venv/bin/activate
bash scripts/install-locked.sh
```

## Configure the active site

Provision a dedicated PostgreSQL database and a login that owns its application schema and objects. Each new worker runs Alerta's schema SQL during startup. For a first deployment, bring up one worker against an empty database. In a two-site installation, point the active site at the writable primary.

Provide `DATABASE_URL` and `SECRET_KEY` through the service environment. Use a PostgreSQL URI such as `postgresql:///fastpath` for a local Unix socket with peer authentication. For remote TLS connections, use the primary's DNS name and configure libpq certificate verification. Generate at least 32 random bytes for the signing secret and encode them as hex or base64 for storage. Supply the same secret on restarts and after failover. Fastpath requires at least 32 UTF-8 bytes after excluding leading and trailing whitespace from the length check.

Set `ALERTA_SVR_CONF_FILE` to the absolute path of a service-owned Python configuration file. This example uses local accounts. Replace the administrator address with the intended operator's address.

```python
DATABASE_RAISE_ON_ERROR = True
AUTH_REQUIRED = True
ALLOW_READONLY = False
DEBUG = False
SIGNUP_ENABLED = False
ADMIN_USERS = ['operator@example.org']
```

Alerta first loads its defaults, then `/etc/alertad.conf`, then the file selected by `ALERTA_SVR_CONF_FILE`. Recognized environment variables such as `DATABASE_URL`, `SECRET_KEY`, `AUTH_REQUIRED`, and `DEBUG` override the files. When a Python caller passes a configuration dictionary to the factory, it takes precedence. Fastpath checks these final values before initializing the database. It rejects anonymous access to protected routes, an upstream default signing secret, debug mode, and database URLs outside the `postgresql://` and `postgres://` schemes. The required `DATABASE_RAISE_ON_ERROR = True` propagates connection and schema initialization failures so the worker stops.

## Choose a connection budget

The default `FASTPATH_POOL_SIZE=0` opens a connection on demand and closes it at teardown. Use this setting for the compatibility baseline or when pointing the app at PgBouncer. To try native pooling, set `FASTPATH_POOL_SIZE=8` and `FASTPATH_POOL_TIMEOUT=2` in the environment or the service configuration. Eight is the benchmark's per-worker limit. Size your deployment from its actual concurrency.

The native pool is lazy and local to each worker process. For example, two VMs with two Gunicorn processes each and a pool of eight can open 32 application connections. Budget for any workers that stay active in the other site, rolling restarts, and PostgreSQL administration, replication and monitoring. Set Gunicorn threads explicitly when comparing concurrency.

Checkout checks for a writable connection. Its deadline covers waiting for a slot, connecting, and checking the writer role. Exhaustion or inability to acquire a writer returns HTTP 503. A slow connection attempt retains its slot until it finishes. Configure SQL and network timeouts separately for in-flight operations. Teardown rolls back pending work and resets the session before reuse. The app never automatically replays a write after a broken connection. A lost response around commit needs reconciliation using application IDs.

## Decode wide PostgreSQL history entries

If your senders include long text in alert history, set `FASTPATH_HISTORY_TOKENIZER = True` in the Python service configuration and restart the API workers. The optional decoder reads PostgreSQL composite fields before the existing typed casts, site lookup and serializer. Records shorter than 256 characters use the stock psycopg decoder. Remove the setting and restart the workers to roll back.

On a 100,000-alert test with 99 wide entries per alert, full detail reads used 16–55% less worker CPU, depending on sender text. The one-entry fixture cost about 0.03 ms more CPU per full read. Measure the actual mixture of short, quoted and escaped records at your site. [Six-shape benchmark and reproduction commands](https://github.com/steliosx/alerta-fastpath/blob/4ea742ec024ff20fa5f67b1ceb7407ce3e08d5c1/bench/results/2026-12-03-history-tokenizer.md)

## Start and check the API

Run this command in the configured service environment. The loopback listener is suitable for a TLS reverse proxy on the same host.

```bash
gunicorn --workers 1 --bind 127.0.0.1:8080 'alerta.fastpath:create_app()'
```

The installed `alertad run` command uses the same guarded factory for local development and rejects Flask debug mode and the interactive debugger. The package-level `alerta.create_app` alias also exposes the guarded factory to Python callers and Flask autodiscovery. Use Gunicorn for the deployed service.

Check the service from a second shell. With PostgreSQL available, the first command returns `OK`. The second prints `401` for an unauthenticated alert read.

```bash
curl --fail --silent --show-error http://127.0.0.1:8080/management/gtg
curl --silent --output /dev/null --write-out '%{http_code}\n' http://127.0.0.1:8080/alerts
```

The public `/management/gtg` probe executes `SELECT true`. Confirm the PostgreSQL writer role separately before directing traffic to a promoted site. Scope external access to the management routes at the reverse proxy. Use API credentials for housekeeping calls. If the deployment uses Alerta's `AUTH_PROXY` mode, restrict the listener to the authenticating proxy and have it replace client-supplied identity and role headers.

Fastpath sends `Cache-Control: private, no-store` on every application response, including authenticated reads and errors. Configure each site's ingress, reverse proxy, and CDN to honor that directive and bypass storage for the API. Purge previously cached responses when switching an existing route to Fastpath.

For the example local administrator, run `alertad user --email operator@example.org` once in the same configured environment and enter the password at the prompt. Check the account with `curl --user operator@example.org http://127.0.0.1:8080/alerts`, which also prompts for the password.

## Site-owned Python hooks

Zabbix 7.0 LTS, the generic inbound mapper and tenant-routed outbound notifications are the supported external integrations. The production factory skips discovery of legacy vendor receivers. Use the [integration guide](integrations.md) for payloads, authentication, batching and delivery behavior. The Fastpath management properties endpoint returns 404 so receiver credentials, process environment and request headers stay private.

Install each site's plugin distribution into its Fastpath virtual environment, keeping the fork as the provider of the `alerta` Python package. The plugin publishes its class under the existing `alerta.plugins` entry-point group. Add its name to the configured `PLUGINS` list in the desired execution order and keep any site-specific settings in the same Python configuration. Setting `PLUGINS` replaces the entire list, so include the built-in plugins the site uses.

The existing pre-receive, post-receive, status, action, and routing interfaces remain available. Hooks accepting `config` receive the site configuration, including any per-alert routing overrides. Install the same versions and configure the same plugin order at both sites before a failover.
