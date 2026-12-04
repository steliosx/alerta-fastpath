"""The client core of fastpath-cli: requests, paging, typed errors. Standard library only.

This module has no command-line code. The CLI is one face on it; another face (for example
an MCP server) can use the same functions.
"""
import http.client
import json
import re
import socket
import urllib.error
import urllib.parse
import urllib.request

FULL_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
RETRY_STATUS = (502, 503, 504)

# Exit codes. They are a part of the contract of the tool; do not change a number.
EXIT = {
    "ok": 0,
    "usage": 2,
    "unauthorized": 3,
    "forbidden": 4,
    "not_found": 5,
    "rejected": 6,
    "server": 7,
    "network": 8,
    "partial": 9,
    "unexpected": 10,
}


class Failure(Exception):
    """A failure with a kind from EXIT, the HTTP status when there is one, and a message."""

    def __init__(self, kind, message, http=None, outcome=None):
        super().__init__(message)
        self.kind, self.message, self.http = kind, message, http
        # For a request that can change data: 'unknown' when the request was sent and the
        # answer is not the answer of a done change. An HTTP status does not tell if the
        # server refused before or after it stored the change. 'not_done' is only for a
        # refusal in this tool, before the request was sent.
        self.outcome = outcome

    def as_dict(self):
        out = {"kind": self.kind, "http": self.http, "message": self.message}
        if self.outcome:
            out["outcome"] = self.outcome
        return out


def kind_of(status):
    if status == 401:
        return "unauthorized"
    if status == 403:
        return "forbidden"
    if status == 404:
        return "not_found"
    return "server" if status >= 500 else "rejected"


def is_full_id(value):
    return isinstance(value, str) and bool(FULL_ID.fullmatch(value))


def clean_key(value):
    """The key without spaces at its ends, or None. The server reads only the first word of
    the header, so a key with a space or a control character in it is refused here: the
    server would see, and could repeat, another text than the one this tool knows."""
    key = (value or "").strip()
    if not key:
        return None
    if not re.fullmatch(r"[!-~]+", key):
        raise Failure("usage", "The API key has a space or a character that is not printable ASCII.")
    return key


class NoRedirect(urllib.request.HTTPRedirectHandler):
    """A redirect is not followed: it would send the key to another address."""

    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    """One Alerta endpoint and one API key. The key goes only into the Authorization header."""

    def __init__(self, endpoint, key=None, timeout=30.0, opener=None):
        parts = urllib.parse.urlsplit(endpoint or "")
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise Failure("usage", "The endpoint must be an http or https URL.")
        self.endpoint = endpoint.rstrip("/")
        self._key = clean_key(key)
        self.timeout = timeout
        self._open = opener or urllib.request.build_opener(NoRedirect).open

    def __repr__(self):
        return f"Client({self.endpoint!r})"

    def request(self, method, path, query=None, body=None):
        """One request. Gives (HTTP status, JSON object). A GET is tried a second time after
        a network error or a 502, 503 or 504; a request that can change data is sent one time.

        A Failure of a request that can change data has the outcome 'unknown', for each HTTP
        status: a plugin of the server can give a status such as 401, 403 or 404 after the
        change was stored, and the answer is then the same as for a refusal before it. The
        kind of the Failure still tells what the server said."""
        try:
            return self._request(method, path, query, body)
        except Failure as failure:
            if method != "GET":
                failure.outcome = "unknown"
            raise

    def _request(self, method, path, query, body):
        url = self.endpoint + path
        if query:
            url += "?" + urllib.parse.urlencode(query, doseq=True)
        headers = {"Accept": "application/json", "User-Agent": "fastpath-cli"}
        if self._key:
            headers["Authorization"] = "Key " + self._key
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        attempts = 2 if method == "GET" else 1
        for attempt in range(1, attempts + 1):
            last = attempt == attempts
            request = urllib.request.Request(url, data=data, headers=headers, method=method)
            try:
                with self._open(request, timeout=self.timeout) as response:
                    status, raw = response.status, response.read()
            except urllib.error.HTTPError as error:
                status = error.code
                try:
                    raw = error.read()
                except (OSError, http.client.HTTPException):
                    raw = b""  # The status is known; the text of the error is lost.
                finally:
                    error.close()
                if status in RETRY_STATUS and not last:
                    continue
            except (urllib.error.URLError, http.client.HTTPException, socket.timeout, TimeoutError,
                    ConnectionError, OSError) as error:
                if not last:
                    continue
                reason = getattr(error, "reason", error)
                raise Failure("network", f"No answer from the endpoint: {type(reason).__name__}") from None
            return status, self._decode(status, raw)
        raise AssertionError("not reached")

    def _decode(self, status, raw):
        try:
            answer = json.loads(raw.decode("utf-8")) if raw else {}
        except (UnicodeDecodeError, ValueError):
            answer = None
        if status >= 300:
            message = str((answer.get("message") if isinstance(answer, dict) else None) or f"HTTP {status}")
            if status == 401:
                # The server puts the refused key into its message, so that text is not used.
                message = "The server refused the API key." if self._key else "The server needs an API key."
            elif self._key:
                message = message.replace(self._key, "<key>")
            if 300 <= status < 400:
                raise Failure("unexpected", f"HTTP {status}: the endpoint redirects. Give the final URL.", status)
            raise Failure(kind_of(status), message, status)
        if not isinstance(answer, dict):
            raise Failure("unexpected", f"HTTP {status} without a JSON object.", status)
        return answer

    def pages(self, path, key, query=None, limit=None, page_size=500, has_more=True):
        """All items of a paged list, in the order of the server.

        Gives (items, facts). The loop stops when the server says that there is no more, or
        when 'limit' items are read; 'truncated' is then true if the server has more.
        'totals' has the total of each page that was read. 'shrunk' is true when a page was
        gone because the list became shorter during the read.

        has_more=False is a list whose answer has no 'more' and no total of the list
        (history). It is read until a page is not full or until one item more than 'limit'
        is there, so that 'truncated' comes from an item that was seen.
        """
        query = list(query or [])
        items, page, totals, more, shrunk = [], 1, [], False, False
        # The page size is the same for each page: another size would shift the pages.
        size = page_size if limit is None else min(page_size, limit if has_more else limit + 1)
        while True:
            try:
                _, answer = self.request("GET", path, query + [("page", page), ("page-size", size)])
            except Failure as failure:
                if failure.http == 416 and page > 1:  # The list became shorter while we read it.
                    more, shrunk = False, True
                    break
                raise
            got = answer.get(key)
            if not isinstance(got, list):
                raise Failure("unexpected", f"The answer of {path} has no list '{key}'.")
            items += got
            if has_more:
                if "more" not in answer:
                    raise Failure("unexpected", f"The answer of {path} has no 'more'.")
                totals.append(answer.get("total"))
                more = bool(answer["more"])
            else:
                more = len(got) == size  # A full page can have a next page.
            if limit is not None and (len(items) >= limit if has_more else len(items) > limit):
                break
            if not more or not got:
                break
            page += 1
        total = totals[-1] if totals else None
        if limit is not None and len(items) > limit:  # Items that were seen and are not given.
            items, more = items[:limit], True
        if isinstance(total, int) and total > len(items):
            more = True
        return items, {"returned": len(items), "total": total, "truncated": bool(more), "pages_read": page,
                       "shrunk": shrunk, "totals": totals}

    def whole(self, path, key, query=None, limit=None):
        """A list that the server gives in one answer, without pages (services, groups, tags).
        The total is the count of that answer; 'truncated' tells if 'limit' cut it."""
        _, answer = self.request("GET", path, list(query or []))
        got = answer.get(key)
        if not isinstance(got, list):
            raise Failure("unexpected", f"The answer of {path} has no list '{key}'.")
        items = got if limit is None else got[:limit]
        return items, {"returned": len(items), "total": len(got), "truncated": len(items) < len(got),
                       "pages_read": 1, "shrunk": False, "totals": [len(got)]}

    def alert(self, alert_id):
        """One alert. The server also accepts the start of an id, and the id of the last
        receipt of a duplicate, and then gives the alert that matches. For a full id the
        answer is accepted only when its id is that same text; for the start of an id, when
        its id starts with it."""
        _, answer = self.request("GET", "/alert/" + urllib.parse.quote(alert_id, safe=""))
        alert = answer.get("alert")
        got = alert.get("id") if isinstance(alert, dict) else None
        wanted = alert_id.lower()
        if not isinstance(got, str) or (got != wanted if is_full_id(wanted) else not got.startswith(wanted)):
            raise Failure("unexpected", "The server gave another alert than the requested one"
                          + (f": {got}. The requested text is not the id of that alert (it can be the id "
                             "of its last receipt). Use the id of the alert." if is_full_id(got) else "."))
        return alert

    def rows_for(self, alert_id):
        """Each alert that the server finds for this text as an id: an alert whose id, or
        whose id of the last receipt, starts with the text. The statements of the server
        that change or delete an alert use the same start-of-id rule. The list shows only
        what this key can read; the statements of the server do not have that limit.

        Gives (rows, total, complete). The read stops after three rows. 'complete' is true
        only when the server said that there is no more, the list did not change during the
        read and the total of each page is the count of the rows. When it is false, an alert that is not
        in the rows can be there."""
        items, facts = self.pages("/alerts", "alerts", [("id", alert_id)], limit=3, page_size=3)
        if any(not isinstance(item, dict) for item in items):
            raise Failure("unexpected", "The answer of /alerts has an item that is not an alert.")
        total, totals = facts["total"], facts["totals"]
        complete = (not facts["truncated"] and not facts["shrunk"] and bool(totals)
                    and all(isinstance(n, int) and not isinstance(n, bool) and n == len(items) for n in totals))
        return items, total, complete

    def exact_target(self, alert_id):
        """The one alert with this full id. A Failure when the text is not the id of exactly
        one alert that the server would find for a change."""
        if not is_full_id(alert_id):
            raise Failure("usage", "A change needs the full id (36 characters).")
        rows, total, complete = self.rows_for(alert_id)
        ids = [row.get("id") for row in rows]
        if not rows and complete:
            raise Failure("not_found", f"No alert has the id {alert_id}.", 404)
        if ids != [alert_id] or not complete:
            other = [i for i in ids if i != alert_id and isinstance(i, str)][:2]
            raise Failure("unexpected", f"The id {alert_id} is not the id of exactly one alert on the server"
                          + (": the server finds " + ", ".join(other) + " for it (an id that starts with "
                             "it, or an alert that has it as the id of the last receipt)" if other else "") + ".")
        return rows[0]
