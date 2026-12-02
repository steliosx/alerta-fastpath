// Invoked by operator_browser.py. Credentials arrive on stdin and stay in memory.
const {chromium} = require(process.env.PLAYWRIGHT_CORE || "playwright-core");
const {readFileSync} = require("node:fs");
const assert = require("node:assert/strict");
const {port, key, rows} = JSON.parse(readFileSync(0, "utf8"));
assert(Number.isInteger(port) && port > 0 && port < 65536);
const origin = "http://127.0.0.1:" + port;
let stage = "start isolated Chromium";

async function connectionTrial(browser, rtt) {
    const context = await browser.newContext();
    try {
        const tab = await context.newPage();
        const cdp = await context.newCDPSession(tab);
        const connections = [];
        const url = origin + "/alerts/queue?page-size=10";
        await cdp.send("Network.enable");
        await cdp.send("Network.emulateNetworkConditions", {offline: false, latency: rtt,
            downloadThroughput: 1250000, uploadThroughput: 625000, connectionType: "wifi"});
        cdp.on("Network.responseReceived", ({response}) => {
            if (response.url === url) {
                const timing = response.timing || {};
                connections.push({connection_id: response.connectionId, reused: response.connectionReused,
                    connect_ms: timing.connectStart >= 0 ? timing.connectEnd - timing.connectStart : 0,
                    response_headers_ms: timing.receiveHeadersEnd, protocol: response.protocol});
            }
        });
        await tab.setExtraHTTPHeaders({Authorization: "Key " + key});
        const response = await tab.goto(url);
        assert.equal(response.status(), 200);
        assert.equal((await response.json()).alerts.length, 10);
        // Navigation may have used a speculative socket. Compare successive same-mode
        // fetches and retain the actual connection IDs and reuse flags from Chromium.
        const counts = await tab.evaluate(async path => {
            const received = [];
            for (let i = 0; i < 3; i++) {
                const result = await fetch(path, {cache: "no-store", credentials: "omit"});
                received.push((await result.json()).alerts.length);
            }
            return received;
        }, url);
        assert.deepEqual(counts, [10, 10, 10]);
        assert.equal(connections.length, 4);
        return connections;
    } finally {
        await context.close();
    }
}

async function run() {
    const browser = await chromium.launch({
        executablePath: process.env.CHROMIUM_PATH, chromiumSandbox: true, headless: true,
        args: ["--disable-background-networking", "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1"],
    });
    const results = [];
    try {
        for (const rtt of [0, 50]) {
            const desks = [];
            for (let i = 0; i < 2; i++) {
                stage = "open two operator desks";
                const context = await browser.newContext();
                const page = await context.newPage();
                page.setDefaultTimeout(7000);
                const cdp = await context.newCDPSession(page);
                await cdp.send("Network.enable");
                await cdp.send("Network.emulateNetworkConditions", {
                    offline: false, latency: rtt, downloadThroughput: 1_250_000,
                    uploadThroughput: 625_000, connectionType: "wifi",
                });
                let mutations = 0;
                const windows = [];
                page.on("request", req => {
                    if (req.url().includes("/queue/changes")) windows.push(req.postDataBuffer()?.length || 0);
                    if (req.url().includes("/action") && req.method() === "PUT") ++mutations;
                    assert(!req.url().includes(key));
                });
                stage = "navigate to console";
                const shell = await page.goto(origin + "/operator/");
                assert.equal(shell.status(), 200);
                stage = "submit desk credential";
                await page.locator("#credential").fill(key);
                const start = performance.now();
                await page.locator("#access button").click();
                stage = "render first ten rows";
                await page.locator("#rows tr").nth(9).waitFor();
                const firstVisible = Math.round(performance.now() - start);
                assert.equal(await page.locator("#credential").inputValue(), "");
                desks.push({page, context, cdp, windows, firstVisible, mutations: () => mutations});
            }
            const [first, second] = desks;
            const page = first.page;
            stage = "verify unchanged polls";
            await page.waitForResponse(r => r.url().includes("/queue/changes") && r.status() === 204);
            const data = await page.evaluate(() => performance.getEntriesByType("resource")
                .filter(x => x.name.includes("/queue/changes")).map(x => ({
                    status: x.responseStatus, transferred: x.transferSize,
                    encodedBody: x.encodedBodySize, decodedBody: x.decodedBodySize,
                    responseMs: Math.round(x.duration),
                })));
            const requestSizes = [...first.windows];
            stage = "acknowledge and reconcile both desks";
            const newestOpen = page.locator("#rows tr").filter({has: page.locator("button:enabled")}).first();
            const id = await newestOpen.getAttribute("data-id");
            const start = performance.now();
            await newestOpen.locator("button").click();
            await page.waitForFunction(() => document.querySelector("#action-message").textContent.includes(" · ack · "));
            const confirmed = performance.now();
            await second.page.waitForFunction(id => Array.from(document.querySelectorAll("#rows tr"))
                .some(row => row.dataset.id === id && row.children[4].textContent === "ack"), id);
            const colleague = performance.now();
            assert.equal(first.mutations(), 1);
            stage = "debounce exact resource search";
            await page.locator("#field").selectOption("resource");
            const searched = [];
            page.on("request", req => {
                if (req.url().includes("/queue/changes") && new URL(req.url()).searchParams.has("resource")) {
                    searched.push(new URL(req.url()).searchParams.get("resource"));
                }
            });
            await page.locator("#query").pressSequentially("node-" + (rows - 4), {delay: 15});
            await page.waitForFunction(resource => {
                const shown = document.querySelectorAll("#rows tr");
                return shown.length === 1 && shown[0].children[1].textContent === resource;
            }, "node-" + (rows - 4));
            assert(searched.length >= 1);
            assert(searched.every(v => v === "node-" + (rows - 4)));
            stage = "measure compressed and identity transfers";
            const transport = [];
            await first.cdp.send("Network.setCacheDisabled", {cacheDisabled: true});
            for (const encoding of ["identity", "gzip"]) {
                for (const size of [10, 100]) {
                    const sample = await page.evaluate(async ({credential, size, encoding}) => {
                        const url = location.origin + "/alerts/queue?page-size=" + size;
                        const start = performance.now();
                        const res = await fetch(url, {headers: {Authorization: "Key " + credential, "X-Fastpath-Lab-Encoding": encoding},
                            cache: "no-store", credentials: "omit"});
                        const parsed = await res.json();
                        if (!res.ok || parsed.alerts.length !== size) throw Error("wrong queue size");
                        const received = performance.now();
                        const container = document.createElement("table");
                        for (const row of parsed.alerts) {
                            const tr = container.insertRow();
                            for (const field of ["resource", "event", "status", "severity", "lastReceiveTime"]) {
                                tr.insertCell().textContent = row[field] || "";
                            }
                        }
                        document.body.append(container);
                        await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)));
                        container.remove();
                        const metric = performance.getEntriesByName(url, "resource").at(-1);
                        return {rows: size, encoding: res.headers.get("content-encoding") || "identity",
                            body_bytes: metric.encodedBodySize, transfer_bytes: metric.transferSize,
                            response_ms: Math.round(received - start), next_frame_ms: Math.round(performance.now() - start)};
                    }, {credential: key, size, encoding});
                    assert.equal(sample.encoding, encoding);
                    transport.push(sample);
                }
            }

            stage = "verify visibility policy and signout";
            // Headless Chromium does not occlude windows like a physical display.
            // Drive the actual visibility handler with the two documented states.
            await page.evaluate(() => {
                Object.defineProperty(document, "hidden", {configurable: true, value: true});
                document.dispatchEvent(new Event("visibilitychange"));
            });
            const initial = searched.length;
            await new Promise(resolve => setTimeout(resolve, 1050));
            assert.equal(initial, searched.length);
            const focus = page.waitForResponse(r => r.url().includes("/queue/changes") && r.status() === 200);
            await page.evaluate(() => {
                delete document.hidden;
                document.dispatchEvent(new Event("visibilitychange"));
            });
            await focus;
            await page.locator("#logout").click();
            assert.equal(await page.locator("#rows tr").count(), 0);
            assert(await page.evaluate(() => !localStorage.length && !sessionStorage.length));
            stage = "measure new and reused HTTP connections";
            const connection = await connectionTrial(browser, rtt);
            results.push({http_connections: connection, browser_rtt_ms: rtt, capped_down_mbps: 10, capped_up_mbps: 5,
                first_ten_visible_ms: desks.map(d => d.firstVisible),
                click_to_confirmed_readback_ms: Math.round(confirmed - start),
                click_to_colleague_visible_ms: Math.round(colleague - start),
                resource_timing: data, initial_and_poll_request_body_bytes: requestSizes, table_transport: transport, action_writes: first.mutations(), hidden_refreshes: 0});
            for (const desk of desks) await desk.context.close();
        }
        return {chromium: browser.version(), scenarios: results};
    } finally {
        await browser.close();
    }
}

run().then(result => process.stdout.write(JSON.stringify(result))).catch(error => {
    // Browser driver errors can include action arguments or page content.
    const detail = process.env.FASTPATH_BROWSER_DEBUG ? error.message.replaceAll(key, "[redacted]").slice(0, 1400) : error.name;
    process.stderr.write(stage + ": " + detail + "\n");
    process.exitCode = 1;
});
