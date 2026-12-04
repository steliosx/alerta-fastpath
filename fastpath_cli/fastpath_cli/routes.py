"""The table of the commands. The parser, the 'schema' output and the route test use it.

Each command names the one route that it calls. A command of the kind 'each' calls its route
one time for each selected alert. 'paged': False is a list that the server gives in one answer.
'has_more': False is a paged list whose answer has no 'more'.
'done' is the HTTP status of a change that was made (200 when the key is absent).
'not_done' has the HTTP statuses that the route gives only before it changes data; with
another failure status the result of the change is unknown. The statuses come from the
handlers in alerta/views/alerts.py:
- action: the plugins before and after the change and the change are in one block, so 400,
  409 and 202 can come after the change. Only 401 and 403 (the check of the key) and 404 (the
  lookup) come before it.
- note, delete: the plugins run before the change only, so each 4xx (and the 202 of note) is
  before it.
- tag, untag: no plugin; each 4xx is before the change.
- send: a plugin can refuse after the alert is stored, so only 401 is before it.
This reads the status only. A plugin that gives 401, 403 or 404 after a change is not covered.
"""

ANY_4XX = tuple(range(400, 500))
ACTION_NOT_DONE = (401, 403, 404)

FILTERS = "Filters as KEY=VALUE (for example status=open, severity=major, environment=Production)."

# name, kind, method, path, the key of the list or object in the answer, help
COMMANDS = [
    {"name": "config", "kind": "get", "method": "GET", "path": "/config",
     "help": "The public configuration of the server. Needs no key."},
    {"name": "status", "kind": "get", "method": "GET", "path": "/management/status",
     "help": "The counters and timers of the server."},
    {"name": "alert", "kind": "get", "method": "GET", "path": "/alert/<alert_id>", "id": True,
     "help": "One alert with its history."},
    {"name": "notes", "kind": "get", "method": "GET", "path": "/alert/<alert_id>/notes", "id": True,
     "help": "The notes of one alert."},
    {"name": "count", "kind": "get", "method": "GET", "path": "/alerts/count", "filters": True,
     "help": "The count of alerts by severity and by status."},
    {"name": "top", "kind": "get", "method": "GET", "path": "/alerts/topn/<kind>", "filters": True, "top": True,
     "help": "The top resources by count, by flapping or by standing time."},
    {"name": "alerts", "kind": "list", "method": "GET", "path": "/alerts", "key": "alerts", "filters": True,
     "help": "The alerts that match. Reads each page, up to --limit."},
    {"name": "history", "kind": "list", "method": "GET", "path": "/alerts/history", "key": "history",
     "has_more": False, "filters": True, "help": "The history entries of the alerts that match."},
    {"name": "environments", "kind": "list", "method": "GET", "path": "/environments", "key": "environments",
     "filters": True, "help": "The environments with their counts."},
    {"name": "services", "kind": "list", "paged": False, "method": "GET", "path": "/services", "key": "services",
     "filters": True, "help": "The services with their counts."},
    {"name": "groups", "kind": "list", "paged": False, "method": "GET", "path": "/alerts/groups", "key": "groups",
     "filters": True, "help": "The alert groups with their counts."},
    {"name": "tags", "kind": "list", "paged": False, "method": "GET", "path": "/alerts/tags", "key": "tags",
     "filters": True, "help": "The tags with their counts."},
    {"name": "heartbeats", "kind": "list", "method": "GET", "path": "/heartbeats", "key": "heartbeats",
     "filters": True, "help": "The heartbeats."},
    {"name": "blackouts", "kind": "list", "method": "GET", "path": "/blackouts", "key": "blackouts",
     "filters": True, "help": "The blackouts."},
    {"name": "send", "kind": "send", "method": "POST", "path": "/alert", "changes": True,
     "not_done": (401,),
     "help": "Send one alert."},
    {"name": "ack", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": "ack", "help": "Acknowledge the selected alerts."},
    {"name": "unack", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": "unack", "help": "Remove the acknowledgement of the selected alerts."},
    {"name": "shelve", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": "shelve", "help": "Shelve the selected alerts."},
    {"name": "unshelve", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": "unshelve", "help": "Unshelve the selected alerts."},
    {"name": "close", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": "close", "help": "Close the selected alerts."},
    {"name": "action", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/action", "changes": True,
     "not_done": ACTION_NOT_DONE, "action": None,
     "help": "Do a named action (also a custom one) on the selected alerts."},
    {"name": "note", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/note", "changes": True,
     "body": "note", "done": 201, "not_done": ANY_4XX + (202,),
     "help": "Add a note to the selected alerts."},
    {"name": "tag", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/tag", "changes": True,
     "not_done": ANY_4XX, "body": "tags", "help": "Add tags to the selected alerts."},
    {"name": "untag", "kind": "each", "method": "PUT", "path": "/alert/<alert_id>/untag", "changes": True,
     "not_done": ANY_4XX, "body": "tags", "help": "Remove tags from the selected alerts."},
    {"name": "delete", "kind": "each", "method": "DELETE", "path": "/alert/<alert_id>", "changes": True,
     "not_done": ANY_4XX, "confirm": True, "help": "Delete the selected alerts. Needs --yes."},
]

# Routes of the server that this version has no command for, each with the cause.
# The route test fails when the server has a route that is not in COMMANDS and not here.
LATER = "a later version"
NOT_FOR_A_KEY = "a login flow for a person; a headless client uses an API key"
EXCLUDED = {
    "/": "the index page of the API", "/_": "a debug route",
    "/alert/<alert_id>/attributes": LATER, "/alert/<alert_id>/status": LATER,
    "/alert/<alert_id>/note/<note_id>": LATER,
    "/alerts/top10/count": "the same as topn", "/alerts/top10/flapping": "the same as topn",
    "/alerts/top10/standing": "the same as topn",
    "/blackout": LATER, "/blackout/<blackout_id>": LATER,
    "/_bulk/alerts": "needs a task queue on the server; this client changes one alert for each request",
    "/_bulk/alerts/action": "needs a task queue on the server",
    "/_bulk/alerts/attributes": "needs a task queue on the server",
    "/_bulk/alerts/status": "needs a task queue on the server",
    "/_bulk/alerts/tag": "needs a task queue on the server",
    "/_bulk/alerts/untag": "needs a task queue on the server",
    "/_bulk/task/<task_id>": "needs a task queue on the server",
    "/customer": LATER, "/customer/<customer_id>": LATER, "/customers": LATER,
    "/embed.js": "a script for web pages", "/oembed": "for web pages", "/oembed.<format>": "for web pages",
    "/group": LATER, "/group/<group_id>": LATER, "/group/<group_id>/users": LATER,
    "/group/<group_id>/user/<user_id>": LATER, "/groups": LATER,
    "/heartbeat": LATER, "/heartbeat/<heartbeat_id>": LATER,
    "/key": LATER, "/key/<path:key>": LATER, "/keys": LATER,
    "/management": "an index page", "/management/gtg": LATER, "/management/healthcheck": LATER,
    "/management/housekeeping": LATER, "/management/manifest": LATER, "/management/metrics": LATER,
    "/management/properties": LATER, "/management/switchboard": LATER,
    "/perm": LATER, "/perm/<perm_id>": LATER, "/perms": LATER, "/scopes": LATER,
    "/user": LATER, "/user/<user_id>": LATER, "/user/<user_id>/attributes": LATER,
    "/user/<user_id>/groups": LATER, "/user/me": LATER, "/user/me/attributes": LATER, "/users": LATER,
    "/userinfo": NOT_FOR_A_KEY, "/auth/login": NOT_FOR_A_KEY, "/auth/logout": NOT_FOR_A_KEY,
    "/auth/cas": NOT_FOR_A_KEY, "/auth/signup": NOT_FOR_A_KEY, "/auth/confirm/<hash>": NOT_FOR_A_KEY,
    "/auth/forgot": NOT_FOR_A_KEY, "/auth/reset/<hash>": NOT_FOR_A_KEY, "/auth/openid": NOT_FOR_A_KEY,
    "/auth/azure": NOT_FOR_A_KEY, "/auth/gitlab": NOT_FOR_A_KEY, "/auth/google": NOT_FOR_A_KEY,
    "/auth/keycloak": NOT_FOR_A_KEY, "/auth/github": NOT_FOR_A_KEY, "/auth/saml": NOT_FOR_A_KEY,
    "/auth/saml/metadata.xml": NOT_FOR_A_KEY,
    "/webhooks/<webhook>": "for monitoring tools that send alerts",
    "/webhooks/<webhook>/<path:path>": "for monitoring tools that send alerts",
}


def covered_paths():
    paths = set()
    for command in COMMANDS:
        if command.get("top"):
            paths |= {command["path"].replace("<kind>", kind) for kind in ("count", "flapping", "standing")}
        else:
            paths.add(command["path"])
    return paths
