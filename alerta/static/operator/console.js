const element = id => document.getElementById(id);
const root = new URL(document.body.dataset.apiRoot, location.origin);
const replayAck = document.body.dataset.replayAck === "on";
const configuredInterval = Number(document.body.dataset.interval);
const interval = Number.isFinite(configuredInterval) && configuredInterval > 0
    ? configuredInterval : 5000;

let authorization = "";
let rows = new Map();
let order = [];
const renderedRows = new Map();
const columns = ["severity", "resource", "event", "environment", "status", "lastReceiveTime"];
let snapshot = null;
let nextCursor = null;
let pageCursor = null;
let timer;
let activeRead;
let generation = 0;
let session = 0;
let serverClock = null;
const writes = new Set();
const awaitingReadback = new Set();
const ackEligible = status => ["open", "UNACK", "RTNUN"].includes(status);

function stopRead() {
    ++generation;
    clearTimeout(timer);
    activeRead?.abort();
    activeRead = null;
}

function clearWindow() {
    snapshot = null;
    nextCursor = null;
    pageCursor = null;
    rows.clear();
    renderedRows.clear();
    order = [];
    element("rows").replaceChildren();
    element("older").disabled = element("newest").disabled = true;
}

function signOut(message = "Signed out.") {
    ++session;
    stopRead();
    authorization = "";
    serverClock = null;
    element("credential").value = "";
    element("query").value = "";
    element("action-message").textContent = "";
    element("timings").textContent = "";
    writes.clear();
    awaitingReadback.clear();
    clearWindow();
    element("access").hidden = false;
    element("desk").hidden = true;
    element("notice").textContent = message;
}

async function api(path, {method = "GET", data, signal, intent} = {}) {
    const url = new URL(path, root);
    const headers = {Authorization: authorization, Accept: "application/json"};
    if (intent) headers["Idempotency-Key"] = intent;
    if (data !== undefined) headers["Content-Type"] = "application/json";
    const response = await fetch(url, {
        method, signal, headers, body: data === undefined ? undefined : JSON.stringify(data),
        cache: "no-store", credentials: "omit", redirect: "error", referrerPolicy: "no-referrer",
    });
    if (!response.ok) {
        const error = new Error("HTTP " + response.status);
        error.status = response.status;
        if (intent && (error.status === 409 || error.status === 503)) {
            const body = await response.json().catch(() => null);
            error.actionState = body?.actionState;
            error.intentConflict = Array.isArray(body?.errors) && body.errors.includes("ack_intent_conflict");
        }
        throw error;
    }
    const value = response.status === 204 ? null : await response.json();
    return {status: response.status, value, url: url.href, date: response.headers.get("Date")};
}

function filters() {
    const params = new URLSearchParams();
    const text = element("query").value.trim();
    if (text) params.set(element("field").value, text);
    return params;
}

function createRow(id) {
    const tr = document.createElement("tr");
    tr.dataset.id = id;
    for (const name of columns) tr.append(document.createElement("td"));
    const action = document.createElement("td");
    const button = document.createElement("button");
    button.type = "button";
    action.append(button);
    tr.append(action);
    return {tr, button, row: null, checking: null};
}

function updateRow(entry, row, checking) {
    const previous = entry.row;
    const {tr, button} = entry;
    if (previous !== row) {
        columns.forEach((name, index) => {
            if (previous && previous[name] === row[name]) return;
            const cell = tr.cells[index];
            const text = String(row[name] ?? "");
            if (cell.textContent !== text) cell.textContent = text;
            if (name === "severity" && cell.dataset.severity !== String(row[name])) {
                cell.dataset.severity = row[name];
            }
        });
        if (!previous || previous.resource !== row.resource || previous.event !== row.event) {
            button.setAttribute("aria-label", "Acknowledge " + row.resource + " " + row.event);
        }
    }
    if (entry.checking !== checking) button.textContent = checking ? "Checking…" : "Acknowledge";
    const disabled = checking || !ackEligible(row.status);
    if (button.disabled !== disabled) button.disabled = disabled;
    entry.row = row;
    entry.checking = checking;
}

function render() {
    const body = element("rows");
    const focused = body.contains(document.activeElement) ? document.activeElement : null;
    for (const [id, entry] of renderedRows) {
        if (!rows.has(id)) {
            entry.tr.remove();
            renderedRows.delete(id);
        }
    }
    const parent = body.firstElementChild ? body : document.createDocumentFragment();
    let next = parent.firstElementChild;
    for (const id of order) {
        let entry = renderedRows.get(id);
        if (!entry) {
            entry = createRow(id);
            renderedRows.set(id, entry);
        }
        updateRow(entry, rows.get(id), writes.has(id) || awaitingReadback.has(id));
        if (entry.tr !== next) parent.insertBefore(entry.tr, next);
        next = entry.tr.nextElementSibling;
    }
    if (parent !== body && parent.firstElementChild) body.append(parent);
    // Moving an existing row can blur its button in browsers using insertBefore.
    if (focused && focused.isConnected && !focused.disabled && document.activeElement !== focused) {
        focused.focus({preventScroll: true});
    }
    const older = element("older");
    const newest = element("newest");
    if (older.disabled !== !nextCursor) older.disabled = !nextCursor;
    if (newest.disabled !== !pageCursor) newest.disabled = !pageCursor;
}

function applyWindow(value) {
    const updated = value.reset ? new Map() : new Map(rows);
    const current = new Set(value.order);
    for (const id of updated.keys()) if (!current.has(id)) updated.delete(id);
    for (const row of value.upserts) updated.set(row.id, row);
    if (value.order.length !== updated.size || current.size !== updated.size
            || value.order.some(id => !updated.has(id))) {
        snapshot = null;
        throw new Error("Queue snapshot could not be reconciled");
    }
    rows = updated;
    order = value.order;
    nextCursor = value.nextCursor;
    snapshot = value.snapshot;
}

function schedule() {
    clearTimeout(timer);
    if (authorization && !document.hidden && !pageCursor) {
        timer = setTimeout(refresh, interval * (0.85 + Math.random() * 0.30));
    }
}

function timings(start, received, url, version) {
    requestAnimationFrame(() => requestAnimationFrame(() => {
        if (version !== generation || !authorization) return;
        const entry = performance.getEntriesByName(url, "resource").at(-1);
        const network = entry ? entry.transferSize + " B transferred" : "transfer size unavailable";
        const paint = Math.round(performance.now() - start);
        element("timings").textContent = Math.round(received - start) + " ms to response · " +
            paint + " ms through the next rendered frame · " + network;
        performance.measure("fastpath.queue.frame", {start, end: performance.now()});
        performance.clearMeasures("fastpath.queue.frame");
    }));
}

async function refresh() {
    if (!authorization || document.hidden || activeRead) return;
    const version = ++generation;
    const controller = new AbortController();
    activeRead = controller;
    const start = performance.now();
    try {
        const params = filters();
        let result;
        if (pageCursor) {
            params.set("page-size", "10");
            params.set("cursor", pageCursor);
            result = await api("alerts/queue?" + params, {signal: controller.signal});
        } else {
            result = await api("alerts/queue/changes?" + params, {
                method: "POST", data: {snapshot}, signal: controller.signal,
            });
        }
        const received = performance.now();
        if (generation !== version) return;
        if (replayAck && result.date) {
            const epoch = Date.parse(result.date);
            if (Number.isFinite(epoch)) serverClock = {epoch, received};
        }
        if (pageCursor) {
            rows = new Map(result.value.alerts.map(row => [row.id, row]));
            order = [...rows.keys()];
            nextCursor = result.value.nextCursor;
        } else if (result.status !== 204) {
            applyWindow(result.value);
        }
        // This generation has revalidated the visible rows. A row outside this
        // window can only become actionable again through a subsequent read.
        const unlock = awaitingReadback.size > 0;
        awaitingReadback.clear();
        if (result.status !== 204 || unlock) render();
        const label = pageCursor ? "Older alerts" : "Newest alerts";
        element("notice").textContent = label + " · " + order.length +
            " shown · checked " + new Date().toLocaleTimeString();
        timings(start, received, result.url, version);
    } catch (error) {
        if (generation !== version) return;
        if (error.status === 401 || error.status === 403) {
            signOut("Queue access denied. Enter a credential with read access.");
        } else {
            snapshot = null;
            element("notice").textContent = pageCursor
                ? "Queue refresh failed. Displayed rows may be stale. Select Refresh to check this page again."
                : "Queue refresh failed. Displayed rows may be stale.";
        }
    } finally {
        if (activeRead === controller) {
            activeRead = null;
            schedule();
        }
    }
}

function replaceRead(delay = 0, resetPage = true) {
    stopRead();
    snapshot = null;
    if (resetPage) clearWindow();
    if (!document.hidden) timer = setTimeout(refresh, delay);
}

async function intentSlot(id) {
    // Per-tab storage survives reloads. Keep business fields and credentials out.
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(id));
    return "fastpath-ack-v1." + Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
}

function loadIntent(slot) {
    let nonce = sessionStorage.getItem(slot);
    if (!nonce) {
        // A desk with a fast wall clock can otherwise mint an already inadmissible intent.
        const now = serverClock ? serverClock.epoch + performance.now() - serverClock.received : Date.now();
        nonce = "v2." + Math.floor(now / 1000) + "." + crypto.randomUUID();
        sessionStorage.setItem(slot, nonce);
    }
    return nonce;
}

async function acknowledge(id) {
    if (!authorization || writes.has(id) || awaitingReadback.has(id) || !ackEligible(rows.get(id)?.status)) return;
    const identity = session;
    writes.add(id);
    render();
    const path = "alert/" + encodeURIComponent(id);
    const message = element("action-message");
    let submitted = false;
    let slot;
    let intent;
    const start = performance.now();
    try {
        if (replayAck) {
            try {
                slot = await intentSlot(id);
                if (identity !== session) return;
                intent = loadIntent(slot);
            } catch {
                message.textContent = "This tab could not store the ACK intent. Enable session storage before acknowledging.";
                return;
            }
        }
        const actionPath = replayAck ? "operator/alerts/" + encodeURIComponent(id) + "/ack" : path + "/action";
        const action = await api(actionPath, {method: "PUT", data: {action: "ack"}, intent});
        submitted = true;
        if (identity !== session) return;
        if (replayAck && action.value?.actionState === "in_progress") {
            message.textContent = "The original ACK is still in progress. Refresh the alert or retry this same intent.";
            return;
        }
        if (replayAck && action.value?.actionState !== "completed") throw new Error("Unexpected ACK receipt");
        const detail = await api(path + "?view=operator-ack");
        if (identity !== session) return;
        const actual = detail.value.alert;
        if (actual.id !== id) throw new Error("Alert identity changed");
        stopRead(); // Older reads may finish after the action's confirmed readback.
        snapshot = null;
        if (rows.has(id)) rows.set(id, {...rows.get(id), status: actual.status, updateTime: actual.updateTime});
        render();
        if (replayAck && sessionStorage.getItem(slot) === intent) sessionStorage.removeItem(slot);
        if (replayAck && ackEligible(actual.status)) {
            message.textContent = "The recorded ACK completed. The alert currently reads " + actual.status +
                ". Select Acknowledge again only to start a new intent.";
            return;
        }
        const elapsed = Math.round(performance.now() - start);
        message.textContent = (action.status === 202 ? "Action accepted" : "Action read back") +
            " · " + actual.resource + " · " + actual.status + " · " + elapsed + " ms";
    } catch (error) {
        if (identity !== session) return;
        if (error.status === 401) {
            signOut("Credential expired. Sign in again before checking the action.");
        } else if (replayAck && !submitted && (error.status === 410 || error.intentConflict)) {
            message.textContent = error.status === 410
                ? "ACK receipt time is outside the allowed window. Check the alert history and the desk and server clocks."
                : "The saved ACK belongs to different alert details. Review the alert history before starting another action.";
            if (window.confirm("Have you checked the alert history and decided to discard this saved intent?") &&
                    sessionStorage.getItem(slot) === intent) sessionStorage.removeItem(slot);
        } else if (replayAck && error.status === 409 && error.actionState === "rejected" && !submitted) {
            awaitingReadback.add(id);
            message.textContent = "ACK declined because the alert state changed. Refreshing its current state.";
            if (sessionStorage.getItem(slot) === intent) sessionStorage.removeItem(slot);
        } else if (replayAck && error.status === 503 && error.actionState === "busy" && !submitted) {
            message.textContent = "The alert is busy. Retry this same intent after refreshing.";
        } else if (replayAck && (error.status === 409 || error.status === 404) && !submitted) {
            message.textContent = "Replay-safe ACK is unavailable for this alert or configuration. Check with your administrator.";
        } else if (error.status === 403 && !submitted) {
            message.textContent = "Your credential cannot acknowledge this alert.";
        } else {
            awaitingReadback.add(id);
            message.textContent = replayAck
                ? "Action outcome requires confirmation. A retry in this tab will reuse the same intent."
                : "Action outcome requires confirmation. The first request may still finish. Check the alert history before retrying.";
        }
    } finally {
        if (identity === session) {
            writes.delete(id);
            render();
            // A read reconciles membership after action or ambiguous transport failure.
            // Never replay an action on an HTTP or network error.
            replaceRead(0, false);
        }
    }
}

element("access").addEventListener("submit", event => {
    event.preventDefault();
    const input = element("credential");
    if (!window.isSecureContext) {
        input.value = "";
        element("notice").textContent = "Open this console over HTTPS to use a desk credential.";
        return;
    }
    if (!input.value.trim()) return;
    authorization = element("method").value + " " + input.value.trim();
    input.value = "";
    ++session;
    clearWindow();
    element("access").hidden = true;
    element("desk").hidden = false;
    element("notice").textContent = "Opening the queue…";
    replaceRead(0);
});
element("logout").addEventListener("click", () => signOut());
element("field").addEventListener("change", () => replaceRead(0));
element("query").addEventListener("input", () => {
    element("notice").textContent = "Searching…";
    replaceRead(250);
});
element("refresh").addEventListener("click", () => replaceRead(0, false));
element("newest").addEventListener("click", () => replaceRead(0));
element("older").addEventListener("click", () => {
    if (nextCursor) {
        pageCursor = nextCursor;
        nextCursor = null;
        element("older").disabled = true;
        replaceRead(0, false);
    }
});
element("rows").addEventListener("click", event => {
    const row = event.target.closest("button")?.closest("tr");
    if (row) acknowledge(row.dataset.id);
});
document.addEventListener("visibilitychange", () => {
    if (document.hidden) stopRead();
    else replaceRead(0, false);
});
window.addEventListener("focus", () => {
    if (!document.hidden && authorization) replaceRead(0, false);
});
window.addEventListener("pagehide", () => signOut());
