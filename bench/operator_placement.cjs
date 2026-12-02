const {chromium} = require(process.env.PLAYWRIGHT_CORE || "playwright-core");
const {readFileSync} = require("node:fs");
const assert = require("node:assert/strict");
const {port, key, rtt} = JSON.parse(readFileSync(0, "utf8"));
assert(Number.isInteger(port) && port > 0 && port < 65536);
assert([0, 10, 50, 100].includes(rtt));
let stage = "launch placement browser";

async function main() {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH,
        chromiumSandbox: true, headless: true, args: ["--disable-background-networking",
            "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1"]});
    try {
        const samples = [];
        for (let i = 0; i < 3; i++) {
            stage = "warm up desk";
            const context = await browser.newContext();
            const page = await context.newPage();
            page.setDefaultTimeout(12000);
            const cdp = await context.newCDPSession(page);
            await cdp.send("Network.enable");
            await cdp.send("Network.emulateNetworkConditions", {offline: false, latency: rtt,
                downloadThroughput: 1250000, uploadThroughput: 625000, connectionType: "wifi"});
            await page.goto("http://127.0.0.1:" + port + "/operator/");
            await page.locator("#credential").fill(key);
            stage = "time first queue";
            const started = performance.now();
            await page.locator("#access button").click();
            await page.locator("#rows tr").nth(9).waitFor();
            const queue = Math.round(performance.now() - started);
            stage = "time acknowledgement readback";
            const row = page.locator("#rows button:enabled").first();
            const click = performance.now();
            await row.click();
            await page.waitForFunction(() => document.querySelector("#action-message").textContent.includes(" · ack · "));
            samples.push({first_ten_visible_ms: queue, click_to_confirmed_ack_ms: Math.round(performance.now() - click)});
            await context.close();
        }
        process.stdout.write(JSON.stringify({chromium: browser.version(), samples}));
    } finally {
        await browser.close();
    }
}
main().catch(error => { process.stderr.write(stage + ": " + error.name + "\n"); process.exitCode = 1; });
