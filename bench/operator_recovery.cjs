// Exercise two authenticated desks across distinct uncertain-write outcomes.
const {chromium} = require(process.env.PLAYWRIGHT_CORE || 'playwright-core');
const {existsSync, readFileSync, writeFileSync} = require('node:fs');
const {setTimeout: delay} = require('node:timers/promises');
const assert = require('node:assert/strict');
const {randomUUID} = require('node:crypto');
const {port, key, colleagueKey, rows, targetId, decoyId, lateWaitFile, retryPendingFile, staleId} = JSON.parse(readFileSync(0, 'utf8'));
assert(Number.isInteger(port) && port > 0 && port < 65536);
assert(key && colleagueKey && key !== colleagueKey);
assert(targetId && decoyId && targetId !== decoyId);
const oldResource = 'node-' + (rows - 2);
const currentResource = 'node-' + (rows - 4);
let stage = 'launch browser';

function gate() {
    let open;
    const opened = new Promise(resolve => { open = resolve; });
    return {open, opened};
}

async function openDesk(browser, credential) {
    const context = await browser.newContext();
    const page = await context.newPage();
    page.setDefaultTimeout(6000);
    const writes = [];
    page.on('request', request => {
        const path = new URL(request.url()).pathname;
        if (request.method() === 'PUT' && (path.endsWith('/action') || path.endsWith('/ack'))) writes.push(path);
    });
    await page.goto('http://127.0.0.1:' + port + '/operator/');
    await page.locator('#credential').fill(credential);
    await page.locator('#access button').click();
    await page.locator('#rows tr').nth(9).waitFor();
    const firstIds = await page.locator('#rows tr').evaluateAll(entries => entries.map(row => row.dataset.id));
    assert(firstIds.includes(targetId));
    assert(!firstIds.includes(decoyId));
    await page.locator('#field').selectOption('resource');
    return {page, writes};
}

// Serialized into each page by Playwright. The other tenant has the same resource.
function showsOnlyTarget({resource, id, status}) {
    const displayed = document.querySelectorAll('#rows tr');
    return displayed.length === 1 && displayed[0].dataset.id === id &&
        displayed[0].children[1].textContent === resource && displayed[0].children[4].textContent === status;
}

async function holdFreshRead(page) {
    // Buffer a real, complete response before pausing delivery to refresh().
    // An AbortController cannot retract data already received by an adapter.
    await page.evaluate(resource => {
        const fetch = window.fetch;
        window.fetch = async (input, init) => {
            const url = new URL(input, location.href);
            if (!url.pathname.endsWith('/queue/changes') || url.searchParams.get('resource') !== resource ||
                    init?.method !== 'POST' || JSON.parse(init.body).snapshot !== null) {
                return fetch(input, init);
            }
            window.fetch = fetch;
            const response = await fetch(input, init);
            const value = await response.json();
            if (!response.ok || !value.reset || value.upserts?.length !== 1 || value.upserts[0].status !== 'open') {
                throw new Error('Expected a successful open-row snapshot before the action');
            }
            const held = new Promise(resolve => { window.releaseOldDeskRead = resolve; });
            response.json = async () => { await held; return value; };
            return response;
        };
    }, currentResource);
    await page.locator('#refresh').click();
    await page.waitForFunction(() => typeof window.releaseOldDeskRead === 'function');
}

async function lateCommit(first, colleague, openTarget, ackTarget) {
    stage = 'hold original ACK inside PostgreSQL until an explicit retry reaches the same row lock';
    const {page} = first;
    await page.locator('#query').fill(currentResource);
    await page.waitForFunction(showsOnlyTarget, openTarget);
    const path = retryPendingFile ? '/operator/alerts/' + targetId + '/ack' : '/alert/' + targetId + '/action';
    let nonce;
    let upstreamStatus;
    if (retryPendingFile) {
        await page.evaluate(() => {
            const now = Date.now.bind(Date);
            Date.now = () => now() + 48 * 3600_000;
        });
    }
    await page.route('**' + path, async route => {
        if (retryPendingFile) {
            const observed = route.request().headers()['idempotency-key'];
            assert(observed && (!nonce || observed === nonce), 'Browser changed the ACK intent');
            assert(Math.abs(Number(observed.split('.')[1]) - Date.now() / 1000) < 30,
                'A fast workstation clock changed the submitted issue time');
            nonce = observed;
        }
        if (upstreamStatus) return route.continue();
        // Model a gateway timeout: the real upstream request outlives its client response.
        upstreamStatus = route.fetch({timeout: 45_000}).then(response => response.status(), () => 0);
        const deadline = Date.now() + 15_000;
        while (!existsSync(lateWaitFile) && Date.now() < deadline) await delay(25);
        assert(existsSync(lateWaitFile), 'Original UPDATE did not block inside PostgreSQL');
        await route.fulfill({status: 504, body: ''});
    });
    const button = page.locator('#rows button');
    await button.click();
    await page.waitForFunction(() => document.querySelector('#action-message').textContent.includes('requires confirmation'));
    await page.waitForFunction(() => document.querySelector('#rows button')?.disabled === false);
    assert(await page.evaluate(showsOnlyTarget, openTarget));
    assert(await colleague.page.evaluate(showsOnlyTarget, openTarget));
    assert.deepEqual(first.writes, [path]);

    stage = 'explicit retry after fresh open read while the first ACK can still commit';
    const retry = page.waitForResponse(r => r.request().method() === 'PUT' && new URL(r.url()).pathname === path);
    await button.click();
    const response = await retry;
    if (retryPendingFile) {
        assert.equal(response.status(), 202);
        assert.equal((await response.json()).actionState, 'in_progress');
        const check = (alert, body) => page.request.put('http://127.0.0.1:' + port + '/operator/alerts/' + alert + '/ack',
            {data: body, headers: {Authorization: 'Key ' + key, 'Idempotency-Key': nonce}});
        const conflict = await check(targetId, {action: 'ack', text: 'different'});
        assert.equal(conflict.status(), 409);
        assert.deepEqual((await conflict.json()).errors, ['ack_intent_conflict']);
        assert.equal((await check(decoyId, {action: 'ack'})).status(), 404);
        writeFileSync(retryPendingFile, '', {flag: 'wx'});
        assert.equal(await upstreamStatus, 200);
        const completed = await check(targetId, {action: 'ack'});
        assert.equal(completed.status(), 200);
        assert.equal((await completed.json()).actionState, 'completed');
    } else {
        assert.equal(response.status(), 200);
    }
    assert.equal(await upstreamStatus, 200);
    await page.waitForFunction(showsOnlyTarget, ackTarget);
    await colleague.page.waitForFunction(showsOnlyTarget, ackTarget);
    assert.deepEqual(first.writes, [path, path]);
    assert.deepEqual(colleague.writes, []);
    return {original_blocked_before_504: true, fresh_read_while_original_blocked: 'open',
        explicit_retry_after_open_read: true, target_writers_blocked_before_release: retryPendingFile ? 1 : 2,
        retry_status: response.status(), completed_replay_checked: Boolean(retryPendingFile),
        clock_ahead_48h_checked: Boolean(retryPendingFile),
        payload_conflict_and_foreign_scope_checked: Boolean(retryPendingFile), total_action_requests: first.writes.length, colleague_reconciled: true};
}

async function rejectedAfterReopen(first, colleague) {
    stage = 'hold the second desk click after its open read and let the first desk ACK';
    const page = colleague.page;
    const resource = 'node-' + (rows - 3);
    await page.locator('#query').fill(resource);
    await page.waitForFunction(showsOnlyTarget, {id: staleId, resource, status: 'open'});
    const path = '/operator/alerts/' + staleId + '/ack';
    const url = 'http://127.0.0.1:' + port + path;
    const clicked = gate(), send = gate();
    let rejectedKey;
    await page.route('**' + path, async route => {
        rejectedKey = route.request().headers()['idempotency-key'];
        clicked.open();
        await send.opened;
        await route.continue();
    }, {times: 1});
    const response = page.waitForResponse(r => new URL(r.url()).pathname === path && r.request().method() === 'PUT');
    await page.locator('#rows button').click();
    await clicked.opened;
    const firstIntent = 'v2.' + Math.floor(Date.now() / 1000) + '.' + randomUUID();
    const received = await first.page.request.put(url, {data: {action: 'ack'},
        headers: {Authorization: 'Key ' + key, 'Idempotency-Key': firstIntent}});
    send.open();
    assert.equal(received.status(), 200);
    const rejected = await response;
    assert.equal(rejected.status(), 409);
    const rejection = await rejected.json();
    assert.equal(rejection.actionState, 'rejected');
    await page.waitForFunction(() => document.querySelector('#action-message').textContent.includes('ACK declined'));

    stage = 'reopen the alert and replay the rejected intent';
    const reopened = await first.page.request.put('http://127.0.0.1:' + port + '/alert/' + staleId + '/action',
        {data: {action: 'unack'}, headers: {Authorization: 'Key ' + key}});
    assert.equal(reopened.status(), 200);
    assert(rejectedKey && rejectedKey !== firstIntent);
    const replay = await page.request.put(url, {data: {action: 'ack'},
        headers: {Authorization: 'Key ' + colleagueKey, 'Idempotency-Key': rejectedKey}});
    assert.equal(replay.status(), 409);
    assert.deepEqual(await replay.json(), rejection);
    await page.waitForFunction(showsOnlyTarget, {id: staleId, resource, status: 'open'});
    stage = 'discard a saved conflicting intent only after operator confirmation';
    const slot = await page.evaluate(async ({id, nonce}) => {
        const bytes = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id));
        const key = 'fastpath-ack-v1.' + Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, '0')).join('');
        sessionStorage.setItem(key, nonce);
        return key;
    }, {id: staleId, nonce: rejectedKey});
    // The simulated edit exercises a real conflict on the existing receipt.
    await page.route('**' + path, route => route.continue({
        postData: JSON.stringify({action: 'ack', text: 'different from the reserved action'}),
    }), {times: 2});
    const initialWrites = colleague.writes.length;
    for (const discard of [false, true]) {
        const handled = page.waitForEvent('dialog').then(async dialog => {
            assert(dialog.message().includes('discard this saved intent'));
            if (discard) await dialog.accept(); else await dialog.dismiss();
        });
        await Promise.all([handled, page.locator('#rows button').click()]);
        await page.waitForFunction(({key, nonce, discard}) =>
            document.querySelector('#action-message').textContent.includes('different alert details') &&
            sessionStorage.getItem(key) === (discard ? null : nonce), {key: slot, nonce: rejectedKey, discard});
    }
    assert.equal(colleague.writes.length, initialWrites + 2);
    return {stale_operator_ack: 409, same_rejection_after_reopen: true, reopened_state: 'open',
        conflicted_intent_retained_on_cancel: true, conflicted_intent_discarded_on_confirmation: true};
}

async function checkOlderRefresh(page) {
    stage = 'fail a refresh on an older page and recover on the same cursor';
    await page.locator('#query').fill('');
    await page.locator('#rows tr').nth(9).waitFor();
    await page.locator('#older').click();
    await page.waitForFunction(() => document.querySelector('#notice').textContent.startsWith('Older alerts'));
    const rowIds = () => page.locator('#rows tr').evaluateAll(rows => rows.map(row => row.dataset.id));
    const expected = await rowIds();
    assert.equal(expected.length, 10);
    const olderPattern = '**/alerts/queue?*';
    await page.route(olderPattern, route => route.abort('failed'), {times: 1});
    await page.locator('#refresh').click();
    await page.waitForFunction(() => document.querySelector('#notice').textContent.includes('Select Refresh'));
    await page.locator('#refresh').click();
    await page.waitForFunction(() => document.querySelector('#notice').textContent.startsWith('Older alerts'));
    assert.deepEqual(await rowIds(), expected);
}

async function run() {
    const browser = await chromium.launch({executablePath: process.env.CHROMIUM_PATH, chromiumSandbox: true,
        headless: true, args: ['--disable-background-networking', '--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1']});
    const releaseOld = gate();
    const releaseRetryRead = gate();
    const releaseRecovery = gate();
    try {
        stage = 'open two customer-scoped desks';
        const first = await openDesk(browser, key);
        const colleague = await openDesk(browser, colleagueKey);
        const page = first.page;
        const openTarget = {id: targetId, resource: currentResource, status: 'open'};
        const ackTarget = {...openTarget, status: 'ack'};
        await colleague.page.locator('#query').fill(currentResource);
        await colleague.page.waitForFunction(showsOnlyTarget, openTarget);
        if (lateWaitFile) {
            const result = {chromium: browser.version(), ...await lateCommit(first, colleague, openTarget, ackTarget)};
            if (retryPendingFile) result.stale_click = await rejectedAfterReopen(first, colleague);
            return result;
        }

        const oldFetched = gate();
        const deliveredOld = gate();
        const queuePattern = '**/queue/changes*';
        await page.route(queuePattern, async route => {
            const request = route.request();
            const resource = new URL(request.url()).searchParams.get('resource');
            if (resource === oldResource) {
                const response = await route.fetch();
                oldFetched.open(response.status());
                await releaseOld.opened;
                try { await route.fulfill({response}); } finally { deliveredOld.open(); }
                return;
            }
            await route.continue();
        });
        stage = 'hold old query and deliver new query';
        await page.locator('#query').fill(oldResource);
        assert.equal(await oldFetched.opened, 200);
        await page.locator('#query').fill(currentResource);
        await page.waitForFunction(showsOnlyTarget, openTarget);
        releaseOld.open();
        await deliveredOld.opened;
        await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
        assert(await page.evaluate(showsOnlyTarget, openTarget));
        await page.unroute(queuePattern);

        stage = 'lose first action before forwarding and fail the first reconciliation read';
        let forward = false;
        let failedRead = false;
        let droppedBeforeForward = 0;
        const forwarded = [];
        const confirmed = gate();
        const isTargetReset = request => {
            const url = new URL(request.url());
            return url.pathname.endsWith('/queue/changes') && url.searchParams.get('resource') === currentResource &&
                request.method() === 'POST' && request.postDataJSON()?.snapshot === null;
        };
        await page.route(queuePattern, async route => {
            if (forward) {
                // Hold scheduled polls too, so none can reveal the committed ACK before the repeat-click check.
                await releaseRecovery.opened;
            } else if (droppedBeforeForward && isTargetReset(route.request())) {
                if (!failedRead) {
                    failedRead = true;
                    await route.abort('failed');
                    return;
                }
                await releaseRetryRead.opened;
            }
            await route.continue();
        });
        const actionPattern = '**/action';
        await page.route(actionPattern, async route => {
            if (!forward) {
                droppedBeforeForward++;
                await route.abort('failed');
                return;
            }
            const result = await route.fetch();
            forwarded.push(result.status());
            confirmed.open(result.status());
            await route.abort('failed');
        });
        const ackButton = page.locator('#rows button');
        const actionPath = '/alert/' + targetId + '/action';
        await holdFreshRead(page);
        await ackButton.click();
        await page.waitForFunction(() => document.querySelector('#notice').textContent.includes('Queue refresh failed'));
        assert(failedRead);
        assert(await page.evaluate(showsOnlyTarget, openTarget));
        stage = 'keep acknowledgement disabled on the stale open row after a failed refresh';
        assert(await ackButton.isDisabled());
        stage = 'deliver buffered pre-action response after reconciliation failed';
        await page.evaluate(async () => {
            window.releaseOldDeskRead();
            delete window.releaseOldDeskRead;
            await new Promise(done => setTimeout(done, 0));
        });
        assert(await ackButton.isDisabled());
        // The stale handler could clear the underlying write guard without
        // repainting. Simulate a queued click after bypassing the DOM guard.
        const ignored = await ackButton.evaluate(button => {
            button.disabled = false;
            button.click();
            button.disabled = true;
            return button.isConnected; // an accepted click immediately renders a new button
        });
        assert(ignored, 'A read started before the failed action cleared its retry guard');
        releaseRetryRead.open();
        await page.waitForFunction(() => document.querySelector('#rows button')?.disabled === false);
        assert(await page.evaluate(showsOnlyTarget, openTarget));
        assert(await colleague.page.evaluate(showsOnlyTarget, openTarget));
        assert.equal(droppedBeforeForward, 1);
        assert.deepEqual(first.writes, [actionPath]);
        assert.deepEqual(forwarded, []);

        stage = 'explicitly retry after fresh open read and lose the committed action response';
        forward = true;
        const recoveryRequested = page.waitForRequest(isTargetReset);
        await ackButton.click();
        await recoveryRequested;
        assert.equal(await confirmed.opened, 200);
        await page.waitForFunction(() => document.querySelector('#action-message').textContent.includes('requires confirmation'));
        stage = 'verify second desk and block repeat acknowledgement during reconciliation';
        await colleague.page.waitForFunction(showsOnlyTarget, ackTarget);
        assert(await page.evaluate(showsOnlyTarget, openTarget));
        assert(await ackButton.isDisabled());
        // HTMLElement.click respects the native disabled state without Playwright retrying until enabled.
        await ackButton.evaluate(button => button.click());

        stage = 'release recovery read and verify both desks';
        releaseRecovery.open();
        await page.waitForFunction(showsOnlyTarget, ackTarget);
        await page.waitForResponse(r => r.url().includes('/queue/changes') && r.status() === 204);
        assert(await ackButton.isDisabled());
        assert(await colleague.page.evaluate(showsOnlyTarget, ackTarget));
        assert.deepEqual(first.writes, [actionPath, actionPath]);
        assert.deepEqual(colleague.writes, []);
        assert.deepEqual(forwarded, [200]);
        await page.unroute(actionPattern);
        await page.unroute(queuePattern);
        await checkOlderRefresh(page);
        return {chromium: browser.version(), superseded_search_overwrites: 0,
            ambiguous_action_requests: forwarded.length, dropped_before_forward_requests: droppedBeforeForward,
            total_action_requests: first.writes.length + colleague.writes.length,
            failed_reconciliation_kept_ack_disabled: true, pre_action_response_preserved_retry_guard: true,
            explicit_retry_after_open_read: true,
            reconciled_status: 'ack', observed_subsequent_unchanged_poll: true,
            blocked_duplicate_while_reconciling: true, colleague_reconciled: true,
            older_page_recovered_on_manual_refresh: true};
    } finally {
        releaseOld.open();
        releaseRetryRead.open();
        releaseRecovery.open();
        await browser.close();
    }
}
run().then(result => process.stdout.write(JSON.stringify(result))).catch(error => {
    process.stderr.write(stage + ': ' + error.name + '\n');
    process.exitCode = 1;
});
