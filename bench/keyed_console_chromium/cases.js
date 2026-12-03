const benchOutput = document.createElement('pre');
benchOutput.id = 'verified-result';
document.body.append(benchOutput);
try {
    const check = (value, message) => {if (!value) throw Error(message);};
    document.getElementById('desk').hidden = false;
    const body = document.getElementById('rows');
    const results = [];
    for (const size of [10, 25, 100]) {
        clearWindow();
        const data = Array.from({length:size},(_,i)=>({id:'id-'+i,resource:'node-'+i,event:'test-event',environment:'lab',
            severity:'major',status:'open',lastReceiveTime:'2026-12-03T11:03:00.000Z'}));
        const order = data.map(r=>r.id);
        const delta = (sequence,rows,reset=false) => applyWindow({order:sequence,upserts:rows,reset,nextCursor:null,snapshot:'bench'});
        delta(order, data, true); render();
        // Count actual DOM changes, including detached rows and controls, without modifying the renderer.
        const observer = new MutationObserver(()=>{});
        observer.observe(body,{childList:true,attributes:true,characterData:true,subtree:true});
        const nodeFor = id => [...body.children].find(node=>node.dataset.id===id);
        const getButton = id => nodeFor(id).querySelector('button');
        const first = Math.floor(size/2);
        const focus = getButton('id-'+first);
        focus.focus();
        check(document.activeElement===focus,'initial focus');
        const times=[],renders=[],replaced=[];
        let retainedFocus=0, totalChanges=0;
        for(let i=0;i<72;i++){
            const n=(first+1+i%(size-1))%size;
            const id='id-'+n;
            const prev=[...body.children];
            const record={...data[n],resource:'node-change-'+i,severity:i%2?'critical':'minor'};
            data[n]=record;
            const begun=performance.now();
            delta(order, [record]); render();
            const updated=performance.now();
            const rect=body.getBoundingClientRect();
            const finished=performance.now();
            check(rect.height>0 && body.children.length===size,'visible row count');
            check(nodeFor(id).cells[1].textContent===record.resource &&
                nodeFor(id).cells[0].dataset.severity===record.severity,'changed fields');
            check(getButton(id).getAttribute('aria-label')==='Acknowledge '+record.resource+' test-event','name');
            const notices=observer.takeRecords();
            if(i>=12){
                times.push(updated-begun);
                renders.push(finished-begun);
                retainedFocus+=Number(document.activeElement===focus);
                totalChanges+=notices.length;
                replaced.push(prev.filter((node,k)=>node!==body.children[k]).length);
            }
        }
        const focusedBefore=getButton('id-'+first);
        focusedBefore.focus();
        const reversed=[...order].reverse();
        delta(reversed, []);render();
        check([...body.children].map(r=>r.dataset.id).join()===reversed.join(),'reorder');
        const focusAfterMove=document.activeElement===focusedBefore;
        const retainedAfterMove=getButton('id-'+first)===focusedBefore;
        const stale='id-'+((first+1)%size);
        const shorter=reversed.filter(id=>id!==stale);
        delta(shorter,[]);render();
        check(!nodeFor(stale) && body.children.length===size-1,'removal');
        writes.add('id-'+first);render();
        check(getButton('id-'+first).disabled && getButton('id-'+first).textContent.includes('Checking'),'pending action');
        writes.clear();render();
        check(!getButton('id-'+first).disabled && getButton('id-'+first).textContent==='Acknowledge','clear pending');
        const nonEligible={...data[first],status:'ack'};
        delta(shorter,[nonEligible]);render();
        check(getButton('id-'+first).disabled,'can no longer ack');
        observer.disconnect();
        signOut();
        check(body.children.length===0 && document.getElementById('desk').hidden,'clear on signout');
        document.getElementById('desk').hidden=false;
        results.push({size,times,renders,replaced,totalChanges,retainedFocus,focusAfterMove,retainedAfterMove});
    }
    benchOutput.textContent = JSON.stringify({ok:true,results});
} catch(error) {benchOutput.textContent=JSON.stringify({ok:false,error:String(error),stack:error.stack});}
