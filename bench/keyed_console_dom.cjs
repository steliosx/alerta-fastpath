// Run the real operator JS in headless Chromium with synthetic queue responses.
const assert = require('node:assert/strict');
const cp = require('node:child_process');
const fs = require('node:fs');
const {createHash} = require('node:crypto');
const http = require('node:http');
const os = require('node:os');
const path = require('node:path');
const {promisify} = require('node:util');

const run = promisify(cp.execFile);
const script = 'alerta/static/operator/console.js';
const base = 'f8a02ca1cc5b97fa9f1346b44987a5ef83c7bd0e';
const chrome = process.env.CHROME || 'chromium';
const js = {
    control: cp.execFileSync('git', ['show', base + ':' + script]),
    candidate: fs.readFileSync(script),
};

async function browserTrial() {
    const check = (v, why) => { if (!v) throw new Error(why); };
    const tbody = document.getElementById('rows');
    const result = {};
    const button = id => [...tbody.rows].find(tr => tr.dataset.id === id).querySelector('button');
    const signature = () => [...tbody.rows].map(tr => [
        tr.dataset.id, [...tr.cells].map(td => td.textContent), tr.cells[0].dataset.severity,
        tr.lastElementChild.firstElementChild.disabled, tr.lastElementChild.firstElementChild.getAttribute('aria-label'),
    ]);
    const apply = (ids, changes, reset = false) => {
        applyWindow({reset, order: ids, upserts: changes, snapshot: 'fixture', nextCursor: null});
        render();
    };
    for (const size of [25, 100]) {
        clearWindow();
        const records = Array.from({length: size}, (_, i) => ({id: 'id-'+i, resource: 'node-'+i,
            event: 'alarm', severity: 'major', environment: 'test', status: 'open', lastReceiveTime: 'initial'}));
        const ids = records.map(r => r.id);
        apply(ids, records, true);
        const before = [...tbody.rows];
        const focused = button(ids[4]);
        focused.focus();
        const observer = new MutationObserver(() => {});
        observer.observe(tbody, {childList:true, subtree:true, attributes:true, characterData:true});
        let added = 0, removed = 0, changedCells = 0;
        for (let i=0; i<100; ++i) {
            apply(ids, [{...records[2], lastReceiveTime: 'update-'+i}]);
            for (const m of observer.takeRecords()) {
                if (m.target === tbody) {
                    added += m.addedNodes.length;
                    removed += m.removedNodes.length;
                }
                if (m.target.nodeName === 'TD') changedCells++;
            }
        }
        check(tbody.rows.length === size && tbody.rows[2].cells[5].textContent === 'update-99', 'changed cell');
        result[size] = {added, removed, changedCells, retained:before.filter((tr,i)=>tr===tbody.rows[i]).length,
                        focusAfterUpdate:document.activeElement===focused};
        const active = button(ids[4]);
        active.focus();
        const reordered = [ids[4], ...ids.filter(id => id !== ids[4] && id !== ids[1])];
        const newRow = {...records[0], id:'new-id',resource:'brand-new',status:'ack'};
        reordered.splice(2,0,newRow.id);
        apply(reordered,[newRow]);
        check(JSON.stringify([...tbody.rows].map(tr => tr.dataset.id)) === JSON.stringify(reordered), 'reorder/add/remove');
        check(button(newRow.id).disabled && !button(ids[4]).disabled, 'new status');
        result[size].focusAfterMove = document.activeElement === active && button(ids[4]) === active;
        const changed = {...records[4], resource:'renamed-node', event:'different-alarm', severity:'critical'};
        apply(reordered,[changed]);
        const rendered = button(changed.id).closest('tr');
        check(rendered.cells[0].dataset.severity === 'critical' && rendered.cells[0].textContent === 'critical' &&
              rendered.cells[1].textContent === 'renamed-node' &&
              button(changed.id).getAttribute('aria-label') === 'Acknowledge renamed-node different-alarm',
              'severity styling or accessible button name');
        result[size].final = signature();
        apply(reordered, []);
        observer.takeRecords();
        apply(reordered, []);
        result[size].unchangedMutations = observer.takeRecords().length;
        const beforeBad = JSON.stringify(signature());
        try { apply([...reordered,reordered[0]],[]); throw new Error('duplicate order accepted'); }
        catch (e) { check(e.message.includes('could not be reconciled'), e.message); }
        check(JSON.stringify(signature()) === beforeBad, 'malformed order altered desk');
        observer.disconnect();
    }
    const id = 'id-4';
    authorization = 'Key synthetic-only';
    let resolve, writesSent = 0;
    window.fetch = (url, opts) => {
        check(opts.method === 'PUT' && String(url).endsWith('/'+id+'/action'), 'unexpected mutation');
        writesSent++;
        return new Promise(done => {resolve = done;});
    };
    const pending = acknowledge(id);
    check(button(id).disabled && button(id).textContent === 'Checking…', 'pending guard');
    await acknowledge(id);
    check(writesSent === 1, 'duplicate PUT');
    resolve(new Response('', {status:503}));
    await pending;
    stopRead();
    check(button(id).disabled && button(id).textContent === 'Checking…', 'uncertain action guard');
    await acknowledge(id);
    check(writesSent === 1, 'uncertain PUT repeated');
    window.fetch = async (url,opts) => {
        check(opts.method === 'POST' && String(url).includes('/alerts/queue/changes'), 'unexpected follow-up');
        return new Response(null,{status:204});
    };
    await refresh();
    stopRead();
    check(!button(id).disabled && button(id).textContent==='Acknowledge', 'current 204 unlock');
    window.fetch = () => { writesSent++; return new Promise(done => { resolve=done; }); };
    const late = acknowledge(id);
    signOut();
    check(tbody.rows.length === 0 && document.getElementById('desk').hidden, 'sensitive rows at signout');
    resolve(new Response('{"status":"ok"}',{status:200}));
    await late;
    check(tbody.rows.length === 0 && document.getElementById('action-message').textContent==='' &&
          !authorization && writesSent === 2, 'previous-session response');
    result.guards = {malformedOrderRejected:true, pendingBlocksSecondWrite:true, ambiguousBlocksSecondWrite:true,
                     current204Unlocks:true, previousSessionResultDiscarded:true, signoutRetainedRows:tbody.rows.length};
    return result;
}

async function main() {
    const html = `<!doctype html><html><head><meta charset="utf-8"></head><body data-api-root="/" data-interval="60000">
<form id="access"><input id="credential"><select id="method"></select></form><section id="desk">
<button id="logout"></button><select id="field"></select><input id="query"><button id="refresh"></button>
<table><tbody id="rows"></tbody></table><button id="older"></button><button id="newest"></button>
</section><p id="action-message"></p><p id="notice"></p><p id="timings"></p><pre id="result"></pre>
<script type="module" src="console.js"></script></body></html>`;
    const probe = '\n;(' + browserTrial.toString() + ')().then(v=>document.getElementById("result").textContent=btoa(JSON.stringify(v)))' +
        '.catch(e=>document.getElementById("result").textContent="ERROR "+e.stack);';
    const server = http.createServer((req,res) => {
        const [arm,file] = req.url.slice(1).split('/');
        if (!Object.hasOwn(js,arm)) { res.writeHead(404).end(); return; }
        res.setHeader('Content-Type',file==='console.js'?'application/javascript':'text/html;charset=utf-8');
        res.end(file==='console.js'?Buffer.concat([js[arm],Buffer.from(probe)]):html);
    });
    await new Promise(done => server.listen(0,'127.0.0.1',done));
    const temp = fs.mkdtempSync(path.join(os.tmpdir(),'keyed-desk-'));
    try {
        const report = {base, browser:cp.execFileSync(chrome,['--version'],{encoding:'utf8'}).trim(),
                        source_sha256:Object.fromEntries(Object.entries(js).map(([arm,buf]) =>
                            [arm,createHash('sha256').update(buf).digest('hex')]))};
        for (const arm of Object.keys(js)) {
            const {stdout} = await run(chrome,['--headless','--disable-gpu','--disable-background-networking',
                '--no-first-run','--disable-dev-shm-usage','--user-data-dir='+path.join(temp,arm),
                '--virtual-time-budget=1000','--dump-dom','http://127.0.0.1:'+server.address().port+'/'+arm+'/'],
                {timeout:30000,maxBuffer:4<<20});
            const text = stdout.match(/<pre id="result">([^<]*)<\/pre>/)?.[1];
            assert(text && !text.startsWith('ERROR'),text || 'missing browser result');
            report[arm] = JSON.parse(Buffer.from(text,'base64').toString());
        }
        for (const size of [25,100]) {
            const a=report.control[size], b=report.candidate[size];
            assert.deepEqual(a.final,b.final);
            delete a.final;
            delete b.final;
            assert.equal(a.retained,0); assert.equal(a.added,size*100);
            assert.equal(b.retained,size); assert.equal(b.added,0); assert.equal(b.removed,0);
            assert.equal(b.changedCells,100); assert.equal(b.unchangedMutations,0);
            assert(b.focusAfterUpdate && b.focusAfterMove);
        }
        console.log(JSON.stringify(report,null,2));
    } finally {
        server.close();
        fs.rmSync(temp,{recursive:true,force:true});
    }
}
main().catch(e => { console.error(e.message); process.exitCode=1; });
