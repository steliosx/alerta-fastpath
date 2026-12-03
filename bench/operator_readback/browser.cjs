const assert = require('node:assert/strict');
const fs = require('node:fs');
const {chromium} = require(process.env.PLAYWRIGHT_CORE || 'playwright-core');

const {ports, key, cases, lostId, foreignId} = JSON.parse(fs.readFileSync(0, 'utf8'));
const arms = ['control', 'candidate'];
const timing = {};
let stage = 'launch sandboxed Chromium';

async function signIn(browser, arm) {
    const context = await browser.newContext();
    const page = await context.newPage();
    page.setDefaultTimeout(10000);
    const cdp = await context.newCDPSession(page);
    await cdp.send('Network.enable');
    await cdp.send('Network.setCacheDisabled', {cacheDisabled: true});
    await cdp.send('Network.emulateNetworkConditions', {offline: false, latency: 50,
        downloadThroughput: 1250000, uploadThroughput: 625000, connectionType: 'wifi'});
    const origin = 'http://127.0.0.1:' + ports[arm];
    await page.goto(origin + '/operator/');
    await page.locator('#credential').fill(key);
    await page.locator('#access button').click();
    await page.locator('#rows tr').first().waitFor();
    await page.locator('#field').selectOption('resource');
    return {page, context, origin};
}

async function selectRow(page, resource, id) {
    await page.locator('#query').fill(resource);
    const row = page.locator('#rows tr');
    await page.waitForFunction(({resource, id}) => {
        const rows = document.querySelectorAll('#rows tr');
        return rows.length === 1 && rows[0].dataset.id === id && rows[0].children[1].textContent === resource;
    }, {resource, id});
    return row.locator('button');
}

async function timedAck(desk, arm, spec) {
    const {page, origin} = desk;
    const button = await selectRow(page, spec.resource, spec.id);
    await page.evaluate(() => {
        performance.clearResourceTimings();
        const message = document.getElementById('action-message');
        message.textContent = '';
        document.getElementById('rows').addEventListener('click', () => {
            window.deskClick = performance.now();
        }, {capture: true, once: true});
        const observer = new MutationObserver(() => {
            if (message.textContent.includes(' · ack · ')) {
                window.deskConfirmed = performance.now();
                observer.disconnect();
            }
        });
        observer.observe(message, {childList: true, subtree: true});
    });
    const path = '/alert/' + spec.id;
    const expected = path + (arm === 'candidate' ? '?view=operator-ack' : '');
    const detail = page.waitForResponse(r => r.url() === origin + expected && r.request().method() === 'GET');
    await button.click();
    const response = await detail;
    assert.equal(response.status(), 200);
    const body = (await response.json()).alert;
    assert.equal(body.id, spec.id);
    assert.equal(body.resource, spec.resource);
    assert.equal(body.status, 'ack');
    assert.match(body.updateTime, /Z$/);
    if (arm === 'candidate') assert.deepEqual(Object.keys(body).sort(), ['id', 'resource', 'status', 'updateTime']);
    else assert.equal(body.history.length, spec.size === 'deep' ? 100 : 2);
    await page.waitForFunction(resource => document.getElementById('action-message').textContent.includes(
        ' · ' + resource + ' · ack · '), spec.resource);
    const result = await page.evaluate(({expected, path}) => {
        const read = performance.getEntriesByName(location.origin + expected).at(-1);
        const ack = performance.getEntriesByName(location.origin + path + '/action').at(-1);
        return {click_to_confirmation_ms: window.deskConfirmed - window.deskClick,
            read_ms: read.duration, action_ms: ack.duration, read_cpu_ms: read.serverTiming.find(t => t.name === 'worker').duration,
            action_cpu_ms: ack.serverTiming.find(t => t.name === 'worker').duration, transfer_bytes: read.transferSize,
            encoded_bytes: read.encodedBodySize, decoded_bytes: read.decodedBodySize};
    }, {expected, path});
    assert(result.read_ms > 0 && result.click_to_confirmation_ms > 0 && result.read_cpu_ms > 0);
    assert(result.encoded_bytes > 0 && result.decoded_bytes >= result.encoded_bytes);
    return result;
}

async function lostReply(desk, arm) {
    const {page, origin} = desk;
    const before = await page.request.get(origin + '/alert/' + foreignId + '?view=operator-ack', {
        headers: {Authorization: 'Key ' + key},
    });
    assert.equal(before.status(), 404);
    const button = await selectRow(page, 'lost', lostId);
    const path = origin + '/alert/' + lostId + '/action';
    let writes = 0;
    await page.route(path, async route => {
        ++writes;
        const committed = await route.fetch();
        assert.equal(committed.status(), 200);
        await route.abort('failed');
    });
    await button.click();
    await page.waitForFunction(() => document.getElementById('action-message').textContent.includes('requires confirmation'));
    await page.waitForFunction(id => {
        const row = document.querySelector('#rows tr');
        return row?.dataset.id === id && row.children[4].textContent === 'ack' && row.querySelector('button')?.disabled;
    }, lostId);
    assert.equal(writes, 1);
    await page.unroute(path);
    return {committed_write_forwards: writes, reconciled_status: 'ack', foreign_read: before.status()};
}

async function run() {
    const executablePath = process.env.CHROMIUM_PATH;
    const browser = await chromium.launch({executablePath, chromiumSandbox: true, headless: true,
        args: ['--disable-background-networking', '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1']});
    try {
        const desks = {};
        for (const arm of arms) {
            stage = 'authenticate ' + arm;
            desks[arm] = await signIn(browser, arm);
            timing[arm] = {shallow: [], deep: []};
        }
        for (const [i,spec] of cases.entries()) {
            const order = (Math.floor(i/2) + i%2)%2 ? [...arms].reverse() : arms;
            for (const arm of order) {
                stage = arm + ' ' + spec.resource;
                const result = await timedAck(desks[arm], arm, spec);
                if (!spec.warm) timing[arm][spec.size].push(result);
            }
        }
        for (const arm of arms) {
            stage = arm + ' lost response and tenant denial';
            timing[arm].lost_reply = await lostReply(desks[arm], arm);
        }
        return {chromium: browser.version(), rtt_ms: 50, downstream_bytes_per_sec: 1250000,
            upstream_bytes_per_sec: 625000, arms: timing};
    } finally {
        await browser.close();
    }
}
run().then(result => process.stdout.write(JSON.stringify(result))).catch(error => {
    // Stage names and error classes contain synthetic case labels only.
    process.stderr.write(stage + ': ' + error.name + '\n');
    process.exitCode = 1;
});
