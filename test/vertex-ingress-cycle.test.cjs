const {test} = require('node:test');
const assert = require('node:assert/strict');
const {Readable} = require('node:stream');
const {createRoute, REGIONS} = require('../server/node/vertex-ingress.cjs');

function fixture() {
    let time = 1000;
    const ips = REGIONS.map((_, i) => '192.0.2.' + (i + 1));
    const route = createRoute(async subnet => [ips[REGIONS.findIndex(r => r[1] === subnet)]], () => {}, () => time);
    async function run(statuses, project = 'p', headers = {}) {
        const seen = [];
        const result = await route('https://aiplatform.googleapis.com/v1/projects/' + project +
            '/locations/global/publishers/google/models/test:generateContent',
            {method: 'POST', signal: new AbortController().signal}, async (_, opts) => {
                const status = statuses[seen.length];
                assert.ok(status, 'unexpected upstream call');
                seen.push(ips.indexOf(opts.ingressIp) + 1);
                return {status, headers, body: Readable.from([Buffer.from(JSON.stringify({error:
                    {status:'RESOURCE_EXHAUSTED', message: 'Capacity exhausted'}}))])};
            });
        assert.equal(seen.length, statuses.length);
        return {result, seen};
    }
    return {run, tick: ms => time += ms};
}

test('reset full cycles, enforce bounded backoff and isolate projects', async () => {
    const {run, tick} = fixture();
    for (const seconds of [5,10,20,40,60,60]) {
        const {result, seen} = await run([429,429,429]);
        assert.deepEqual(seen, [1,2,3]);
        assert.equal(result.headers['retry-after'], String(seconds));
        assert.equal((await run([], 'p')).result.status, 429);
        assert.deepEqual((await run([200], 'other')).seen, [1]);
        tick(seconds * 1000);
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
    assert.deepEqual((await run([429,429])).seen, [2,3]);
    tick(5000);
    assert.deepEqual((await run([200])).seen, [1]);
});
