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

    def __init__(self, kind, message, http=None):
        super().__init__(message)
        self.kind, self.message, self.http = kind, message, http

    def as_dict(self):
        return {"kind": self.kind, "http": self.http, "message": self.message}


def kind_of(status):
    if status == 401:
        return "unauthorized"
    if status == 403:
        return "forbidden"
    if status == 404:
        return "not_found"
    return "server" if status >= 500 else "rejected"


def is_full_id(value):
    return bool(FULL_ID.fullmatch(value))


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
        self._key = key
        self.timeout = timeout
        self._open = opener or urllib.request.build_opener(NoRedirect).open

    def __repr__(self):
        return f"Client({self.endpoint!r})"

    def request(self, method, path, query=None, body=None):
        """One request. Gives (HTTP status, JSON object). A GET is tried a second time after
        a network error or a 502, 503 or 504; a request that can change data is sent one time."""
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
                status, raw = error.code, error.read()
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
            if self._key:  # The server puts a refused key into its message.
                message = message.replace(self._key, "<key>")
            if 300 <= status < 400:
                raise Failure("unexpected", f"HTTP {status}: the endpoint redirects. Give the final URL.", status)
            raise Failure(kind_of(status), message, status)
        if not isinstance(answer, dict):
            raise Failure("unexpected", f"HTTP {status} without a JSON object.", status)
        return answer

    def pages(self, path, key, query=None, limit=None, page_size=500):
        """All items of a paged list, in the order of the server.

        Gives (items, facts). The loop stops when the server says that there is no more, or
        when 'limit' items are read; 'truncated' is then true if the server has more.
        """
        query = list(query or [])
        items, page, total, more = [], 1, None, False
        while True:
            # The page size is the same for each page: another size would shift the pages.
            size = page_size if limit is None else min(page_size, limit)
            try:
                _, answer = self.request("GET", path, query + [("page", page), ("page-size", size)])
            except Failure as failure:
                if failure.http == 416 and page > 1:  # The list became shorter while we read it.
                    more = False
                    break
                raise
            got = answer.get(key)
            if not isinstance(got, list):
                raise Failure("unexpected", f"The answer of {path} has no list '{key}'.")
            items += got
            if "more" in answer:
                total, more = answer.get("total", total), bool(answer["more"])
            else:
                # A list without 'more' (history): a full page can have a next page, and
                # 'total' is only the count of this page.
                total, more = None, len(got) == size
            if limit is not None and len(items) >= limit:
                items = items[:limit]
                more = more or (isinstance(total, int) and total > len(items))
                break
            if not more or not got:
                break
            page += 1
        return items, {"returned": len(items), "total": total, "truncated": bool(more), "pages_read": page}

    def alert(self, alert_id):
        """One alert. The server also accepts the start of an id and gives any match; the
        answer is accepted only when its id starts with the requested text."""
        _, answer = self.request("GET", "/alert/" + urllib.parse.quote(alert_id, safe=""))
        alert = answer.get("alert")
        if not isinstance(alert, dict) or not str(alert.get("id", "")).startswith(alert_id.lower()):
            raise Failure("unexpected", "The server gave another alert than the requested one.")
        return alert
