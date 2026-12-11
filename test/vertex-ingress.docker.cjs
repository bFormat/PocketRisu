// Run in a disposable network-isolated Linux container, using its ephemeral test CA.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const https = require('node:https');
const {once} = require('node:events');
const {createModelJobs} = require('/app/server/node/model-jobs.cjs');
const host = 'aiplatform.googleapis.com';
const subnets = ['34.72.0.0/16', '34.82.0.0/16', '34.86.0.0/16'];
const groups = [Array.from({length:10}, (_,i)=>i+1),
    Array.from({length:9}, (_,i)=>i+11), Array.from({length:7}, (_,i)=>i+20)];
const ordered = [];
const sorted = groups.map(g => g.map(i=>'127.0.0.'+i).sort());
for (let i=0;i<10;i++) for (const g of sorted) if (g[i]) ordered.push(Number(g[i].split('.').pop()));
let mode, seen = [];
global.fetch = async url => {
    assert.equal(url.hostname, 'dns.google');
    const index = subnets.indexOf(url.searchParams.get('edns_client_subnet'));
    assert(index >= 0);
    return Response.json({Status: 0, Answer: groups[index].map(i=>({type:1,TTL:600,data:'127.0.0.'+i}))});
};
const body = '{"contents":[]}';
const success = 'data: {"test":true}\n\n';
const failure = msg => JSON.stringify({error:{code:429,status:'RESOURCE_EXHAUSTED',message:msg}});
const server = https.createServer({key:fs.readFileSync('/tmp/key'),cert:fs.readFileSync('/tmp/cert')}, async (req,res) => {
    assert.equal(req.socket.servername, host);
    assert.equal(req.headers.host, host);
    assert.equal(req.headers.authorization, 'Bearer test');
    const chunks = [];
    for await (const part of req) chunks.push(part);
    assert.equal(Buffer.concat(chunks).toString(), body);
    const ip = req.socket.localAddress;
    seen.push(ip);
    if (mode === 'all' || mode === 'quota' || mode === 'retry-after' || ip === '127.0.0.1' ||
        (mode === 'last' && ip !== '127.0.0.' + ordered.at(-1))) {
        res.writeHead(429, mode === 'retry-after' ? {'retry-after':'10'} : {});
        res.end(failure(mode === 'quota' ? 'Quota exceeded' : 'Resource exhausted. Please try again later.'));
    } else res.end(success);
});
(async () => {
    server.listen(443, '0.0.0.0');
    await once(server, 'listening');
    const store = createModelJobs({saveDir: fs.mkdtempSync('/tmp/vertex-jobs-')});
    async function run(project, scenario, ips, expected) {
        seen = []; mode = scenario;
        const job = store.createJob({targetUrl:'https://' + host + '/v1/projects/' + project + '/locations/global/publishers/google/models/gemini-test:streamGenerateContent',
            method:'POST', headers:{authorization:'Bearer test'}, body, chatId: 'test', streaming:true});
        assert.ok(job.jobId);
        await job.runPromise;
        assert.deepEqual(seen, ips.map(i => '127.0.0.' + i));
        assert.equal(fs.readFileSync(store.journalPath(job.jobId),'utf8'), expected);
    }
    try {
        await run('one','normal',[1,11],success);
        await run('one','normal',[11],success);
        await run('one','normal',[20],success);
        await run('two','quota',[1],failure('Quota exceeded'));
        await run('three','retry-after',[1],failure('Resource exhausted. Please try again later.'));
        assert.equal(new Set(ordered).size, 26);
        await run('four','all',ordered,failure('Resource exhausted. Please try again later.'));
        await run('five','last',ordered,success);
        console.log('PASS: 26-IP TLS failover, last-candidate success, rotation, payload, journal, cooldown, quota, Retry-After');
    } finally {store.close(); server.close();}
})().catch(err => {console.error(err); process.exitCode=1; server.close();});
