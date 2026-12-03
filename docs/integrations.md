# Fastpath integration support

| Integration | Entry point | Contract |
| --- | --- | --- |
| Zabbix 7.0 LTS, starting at 7.0.25 | `POST /webhooks/zabbix` | Accept a trigger problem and its recovery under one stable host/trigger identity. |
| Generic inbound mapper | `POST /webhooks/generic/<profile>` | Translate an administrator-defined JSON format into alerts. Use this path for Veeam ONE and other sources. |
| Generic outbound webhook | `FASTPATH_OUTBOUND_TARGETS` | Deliver an alert notification to the destination configured for its stored customer over verified HTTPS. |

The production factory registers two inbound adapters. The legacy CloudWatch, PagerDuty and other vendor modules stay in the upstream source tree for provenance. Their dispatcher names return 404 after authentication. Site-owned Python hooks can still be explicitly installed and selected through `PLUGINS`. The core reject policy, authentication, tenant checks and blackout handling still apply. The standard Alerta JSON endpoint `POST /alert` remains available to existing senders using the alert schema.

## Zabbix events

Configure a JSON POST with a scoped Alerta API key in the Authorization header. Bind the sender credential to one customer and grant `write:webhooks`. In the media type, supply a host identifier, the trigger ID, the event ID, the numeric trigger severity and a problem/recovery value. Configure the recovery operation to send `event_value=0` and the recovery event ID. Verify each macro in its Zabbix operation context before enabling the media type. [Zabbix 7.0 webhook media](https://www.zabbix.com/documentation/7.0/en/manual/config/notifications/media/webhook) · [Macro availability](https://www.zabbix.com/documentation/7.0/en/manual/appendix/macros/supported_by_location)

```json
{"host":"edge-04","trigger_id":"71","event_id":"182","event_value":1,"event_nseverity":5,"text":"Storage unavailable"}
```

For a problem, severity 0 through 5 maps to indeterminate, informational, warning, minor, major and critical, in that order. A recovery uses the alarm model's normal severity. Both produce event `zabbix.trigger.71` for the same resource, service `Zabbix` and the configured default environment. Senders cannot set the stored customer or managed-integration attributes through this adapter. Receipt of telemetry does not acknowledge or change an alarm at the upstream provider.

### Compact responses for individual deliveries

A sender that needs only the stored alert ID can send `Prefer: return=minimal` with a Zabbix or generic POST. A successful single-event response has status 201, a JSON body containing `status` and `id`, and `Preference-Applied: return=minimal`. Omitting the preference returns the usual complete alert including its history. The preference name is case-insensitive and the value is case-sensitive. Conflicting return preferences select the full response. [RFC 7240](https://www.rfc-editor.org/rfc/rfc7240.html#section-4.2) Multi-event successes continue to return the ordered IDs. Errors, blackout responses and partial-batch progress keep their usual response bodies. [Measured receipt sizes, sender throughput and reproduction](../bench/compact_receipts/README.md)

Use the ID to read the current alert when needed. Multiple receipts for the same alert can share that ID. The server performs the same authorization, storage, audit and notification work before choosing the response size. [HTTP return preferences](https://www.rfc-editor.org/rfc/rfc7240.html#section-4.2)

## An administrator-defined inbound profile

This synthetic Veeam-shaped example illustrates the mapper. Match paths and values to a redacted, captured notification from your deployed product version before rollout. Veeam ONE installations can also use their configured notification mechanism to invoke an adapter that emits this JSON. [Veeam ONE notification settings](https://helpcenter.veeam.com/docs/one/userguide/notification.html)

```python
FASTPATH_INBOUND_PROFILES = {
    "veeam": {
        "fields": {"resource": "object.name", "event": "alarm", "severity": "state"},
        "severities": {"Error": "major", "OK": "normal"},
        "service": "Backup",
    }
}
```

```json
{"object":{"name":"backup-01"},"alarm":"Repository free space","state":"Error"}
```

Supply one record or up to 32 records. Receiver requests are limited to 256 KiB before authentication reads the body, including Hawk requests. A smaller configured Flask limit also applies. Receiver audit records contain the route template and event identity and omit the query string and payload. The mapper validates the entire array before processing the first record. Each admitted record subsequently runs the ordinary policy and persistence pipeline. A later blackout, rejection or database failure may leave an earlier record committed. For a mapped multi-record batch, the response header `X-Fastpath-Completed-Items` counts the consecutive records that finished the entire pipeline. A failure on the next record can occur after its database commit. Reconcile that record before retrying. Replaying the entire batch can increment duplicate counts and send additional notifications. Prefer smaller batches when individual disposition or selective retry matters. The stored customer comes from the authenticated context. A profile can select resource, event, severity, text and value. Only the administrator chooses the service and accepted severity translations.

## Outbound notifications

```python
import os

FASTPATH_OUTBOUND_TARGETS = {
    "east": {"url": "https://notify.example.org/events", "bearer": os.environ["EAST_NOTIFY_TOKEN"]}
}
```

Destinations are optional. Each configured customer uses its own per-thread HTTPS session and credentials. Redirects are disabled. Private PKI can use a target-specific absolute `ca_bundle` path. Return `204 No Content` or a successful response with `Content-Length: 0` to allow socket reuse. The service snapshots the stored tenant, destination identity and notification fields immediately after the alert write. A later site hook cannot reroute the notification by changing the Python alert object. The payload contains alert ID, last receipt ID, customer, resource, event, severity, status and duplicate count. The hook runs after accepted alert intake, inline, with one attempt and connect/read inactivity timeouts of one and two seconds. It records a failed delivery and returns control to the ingest pipeline. A crash after database commit can lose a notification. Receivers should deduplicate retries using customer and receipt ID. The laboratory outbox experiment has a separate adoption decision.

## Qualification

`python bench/essential_receivers.py --disposable-local --repetitions 3` launches two tenant credentials, real HTTP workers, a private PostgreSQL cluster and a loopback HTTPS receiver with certificate verification. It checks problem and recovery identity, cross-tenant denial, legacy routes, malformed batch writes, receipt uniqueness, destination isolation and connection reuse. Live Zabbix and Veeam installations still require captured-payload replay. [Operator experiment results](../bench/results/2026-12-02-operator-shift.md)
