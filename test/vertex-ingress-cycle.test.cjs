const {test} = require('node:test');
const assert = require('node:assert/strict');
const {Readable} = require('node:stream');
const {createRoute, REGIONS} = require('../server/node/vertex-ingress.cjs');

function fixture(groups = [[1], [2], [3]]) {
    let time = 1000;
    const route = createRoute(async subnet => {
        const group = groups[REGIONS.findIndex(r => r[1] === subnet)];
        if (group instanceof Error) throw group;
        return group.map(i => '192.0.2.' + i);
    }, () => {}, () => time);
    async function run(statuses, project = 'p', headers = {}, message = 'Capacity exhausted') {
        const seen = [];
        const result = await route('https://aiplatform.googleapis.com/v1/projects/' + project +
            '/locations/global/publishers/google/models/test:generateContent',
            {method: 'POST', signal: new AbortController().signal}, async (_, opts) => {
                const status = statuses[seen.length];
                assert.ok(status, 'unexpected upstream call');
                seen.push(Number(opts.ingressIp.split('.').pop()));
                return {status, headers, body: Readable.from([Buffer.from(JSON.stringify({error:
                    {status:'RESOURCE_EXHAUSTED', message}}))])};
            });
        assert.equal(seen.length, statuses.length);
        return {result, seen};
    }
    return {run, tick: ms => time += ms};
}

test('reset full cycles, enforce bounded backoff and isolate projects', async () => {
    const {run, tick} = fixture();
    let first = 1;
    for (const seconds of [5,10,20,40,60,60]) {
        const {result, seen} = await run([429,429,429]);
        assert.deepEqual(seen, [first, first % 3 + 1, (first + 1) % 3 + 1]);
        assert.equal(result.headers['retry-after'], String(seconds));
        assert.equal((await run([], 'p')).result.status, 429);
        assert.deepEqual((await run([200], 'other')).seen, [first]);
        tick(seconds * 1000);
        first = first % 3 + 1;
    }
    assert.deepEqual((await run([200])).seen, [1]);
    assert.equal((await run([429,429,429])).result.headers['retry-after'], '5');
});

test('partial cooldown survives success; upstream Retry-After stops the request', async () => {
    const {run, tick} = fixture();
    assert.deepEqual((await run([429,200])).seen, [1,2]);
    const paused = await run([429], 'p', {'retry-after':'90'});
    assert.deepEqual(paused.seen, [2]);
    assert.equal(paused.result.headers['retry-after'], '90');
    assert.deepEqual((await run([429,429])).seen, [3,2]);
    tick(5000);
    assert.deepEqual((await run([200])).seen, [1]);
});

test('all 26 unique addresses are tried once and next cycle rotates its start', async () => {
    const groups = [Array.from({length:10}, (_,i)=>i+1),
        Array.from({length:9}, (_,i)=>i+11), Array.from({length:7}, (_,i)=>i+20)];
    const {run, tick} = fixture(groups);
    const a = await run(Array(26).fill(429));
    assert.equal(new Set(a.seen).size, 26);
    assert.deepEqual(a.seen.slice(0,3), [1,11,20]);
    assert.equal(a.result.headers['retry-after'], '5');
    tick(5000);
    const b = await run(Array(26).fill(429));
    assert.deepEqual(b.seen, [...a.seen.slice(1), a.seen[0]]);
    assert.equal(b.result.headers['retry-after'], '10');
});

test('shared IPs are deduplicated and do not leave region cooldown dead ends', async () => {
    const {run,tick} = fixture([[1,2,2], [2,3], [1,3]]);
    assert.deepEqual((await run([429,429,429])).seen, [1,2,3]);
    tick(5000);
    assert.deepEqual((await run([200])).seen, [2]);
});

test('capacity failure does not cool other addresses in the same DNS hint', async () => {
    const {run} = fixture([[1,4], [2], [3]]);
    assert.deepEqual((await run([429,429,429,200])).seen, [1,2,3,4]);
    assert.deepEqual((await run([200])).seen, [4]);
});

test('successful calls rotate, and new DNS addresses join the next request', async () => {
    const groups = [[1],[2],[3]];
    const {run} = fixture(groups);
    assert.deepEqual((await run([200])).seen, [1]);
    assert.deepEqual((await run([200])).seen, [2]);
    assert.deepEqual((await run([200])).seen, [3]);
    groups[0].push(4);
    assert.deepEqual((await run([200])).seen, [4]);
});

test('quota, unknown 429, and upstream Retry-After do not fan out', async () => {
    const {run} = fixture();
    for (const message of ['Quota exceeded', 'rate limit', 'Unknown error', 'Capacity exceeded: quota']) {
        const {result} = await run([429], message, {}, message);
        assert.equal(result.headers['retry-after'], undefined);
    }
    assert.equal((await run([429], 'retry', {'retry-after':'120'})).result.headers['retry-after'], '120');
});

test('DNS failure uses other hints; no candidates causes no upstream request', async () => {
    const {run} = fixture([new Error('DNS timeout'),[2,4],[3]]);
    assert.deepEqual((await run([429,429,200])).seen, [2,3,4]);
    await assert.rejects(fixture([[],[],[]]).run([]), /no US DNS candidate/);
});

test('late failures from an old cycle cannot cool the new cycle', async () => {
    let time = 0;
    const route = createRoute(async () => ['192.0.2.1'], () => {}, () => time);
    const target = 'https://aiplatform.googleapis.com/v1/projects/p/locations/global/publishers/google/models/test:generateContent';
    const arg = {method:'POST', signal:new AbortController().signal};
    const response = status => ({status, headers:{}, body:Readable.from([Buffer.from(JSON.stringify(
        {error:{status:'RESOURCE_EXHAUSTED',message:'Capacity exhausted'}}))])});
    let release, entered;
    const ready = new Promise(r => {entered = r;});
    const first = route(target, arg, async () => { entered(); return new Promise(r => {release = r;}); });
    await ready;
    assert.equal((await route(target,arg,async()=>response(429))).headers['retry-after'],'5');
    time += 5000;
    assert.equal((await route(target,arg,async()=>response(200))).status,200);
    release(response(429));
    await first;
    assert.equal((await route(target,arg,async()=>response(200))).status,200);
});

test('request cancellation stops further candidates', async () => {
    const route = createRoute(async () => ['192.0.2.1','192.0.2.2'], () => {});
    const abort = new AbortController();
    let calls = 0;
    await assert.rejects(route(
        'https://aiplatform.googleapis.com/v1/projects/p/locations/global/publishers/google/models/test:generateContent',
        {method:'POST',signal:abort.signal},
        async () => {
            calls++;
            abort.abort();
            return {status:429,headers:{},body:Readable.from([Buffer.from(JSON.stringify(
                {error:{status:'RESOURCE_EXHAUSTED',message:'Capacity exhausted'}}))])};
        }), {name:'AbortError'});
    assert.equal(calls,1);
});
