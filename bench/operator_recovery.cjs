// Exercise the real client while holding one response and dropping one confirmed write response.
const {chromium} = require(process.env.PLAYWRIGHT_CORE || 'playwright-core');
const {readFileSync} = require('node:fs');
const assert = require('node:assert/strict');
const {port, key, rows} = JSON.parse(readFileSync(0, 'utf8'));
assert(Number.isInteger(port) && port > 0 && port < 65536);
let stage = 'launch browser';

async function run() {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH, chromiumSandbox: true,
        headless: true, args: ['--disable-background-networking', '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1']});
    try {
        const page = await browser.newPage();
        page.setDefaultTimeout(6000);
        await page.goto('http://127.0.0.1:' + port + '/operator/');
        await page.locator('#credential').fill(key);
        await page.locator('#access button').click();
        await page.locator('#rows tr').nth(9).waitFor();
        const oldResource = 'node-' + (rows - 2);
        const currentResource = 'node-' + (rows - 4);
        let fetched, release, delivered;
        const oldFetched = new Promise(resolve => { fetched = resolve; });
        const releaseOld = new Promise(resolve => { release = resolve; });
        const deliveredOld = new Promise(resolve => { delivered = resolve; });
        await page.route('**/queue/changes*', async route => {
            if (new URL(route.request().url()).searchParams.get('resource') !== oldResource) {
                await route.continue();
                return;
            }
            const response = await route.fetch();
            assert.equal(response.status(), 200);
            fetched();
            await releaseOld;
            try { await route.fulfill({response}); } finally { delivered(); }
        });
        stage = 'hold old query and deliver new query';
        await page.locator('#field').selectOption('resource');
        await page.locator('#query').fill(oldResource);
        await oldFetched;
        await page.locator('#query').fill(currentResource);
        const shown = resource => document.querySelectorAll('#rows tr').length === 1 &&
            document.querySelector('#rows tr').children[1].textContent === resource;
        await page.waitForFunction(shown, currentResource);
        release();
        await deliveredOld;
        await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
        assert(await page.evaluate(shown, currentResource));
        stage = 'drop action response after server confirms the write';
        let writes = 0;
        await page.route('**/action', async route => {
            writes++;
            const result = await route.fetch();
            assert.equal(result.ok(), true);
            await route.abort('failed');
        });
        await page.locator('#rows button').click();
        await page.waitForFunction(() => document.querySelector('#action-message').textContent.includes('requires confirmation'));
        await page.waitForFunction(() => document.querySelector('#rows tr')?.children[4].textContent === 'ack');
        const quiet = page.waitForResponse(r => r.url().includes('/queue/changes') && r.status() === 204);
        await quiet;
        assert.equal(writes, 1);
        assert.equal(await page.locator('#rows button').isDisabled(), true);
        return {chromium: browser.version(), superseded_search_overwrites: 0, ambiguous_action_requests: writes,
            reconciled_status: 'ack', observed_subsequent_unchanged_poll: true};
    } finally {
        await browser.close();
    }
}
run().then(result => process.stdout.write(JSON.stringify(result))).catch(error => {
    process.stderr.write(stage + ': ' + error.name + '\n');
    process.exitCode = 1;
});
