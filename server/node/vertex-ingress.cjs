'use strict';

const { isIPv4 } = require('node:net');
const { Readable } = require('node:stream');
const HOST = 'aiplatform.googleapis.com';
const REGIONS = [['us-central', '34.72.0.0/16'], ['us-west', '34.82.0.0/16'], ['us-east', '34.86.0.0/16']];
const TTL = 600_000;
const dnsCache = new Map();

async function addresses(subnet, signal) {
    const cached = dnsCache.get(subnet);
    if (cached?.expires > Date.now()) return cached.ips;
    const url = new URL('https://dns.google/resolve');
    url.search = new URLSearchParams({name: HOST, type: 'A', edns_client_subnet: subnet});
    const res = await fetch(url, {redirect: 'error', signal: AbortSignal.any([signal, AbortSignal.timeout(4000)])});
    if (!res.ok) throw new Error('Vertex ingress DNS failed');
    const data = await res.json();
    const records = (data.Answer || []).filter(r => r.type === 1 && isIPv4(r.data));
    const ips = records.map(r => r.data);
    if (data.Status !== 0 || !ips.length) throw new Error('No Vertex ingress A records');
    dnsCache.set(subnet, {ips, expires: Date.now() + Math.min(TTL, ...records.map(r => r.TTL * 1000))});
    return ips;
}

// Preserve the original error bytes for the journal; never buffer a successful stream.
async function inspect429(response) {
    const chunks = [];
    let bytes = 0;
    const iter = response.body[Symbol.asyncIterator]();
    for (;;) {
        const {done, value} = await iter.next();
        if (done) break;
        chunks.push(value);
        bytes += value.length;
        if (bytes > 65536) {
            response.body = Readable.from((async function* () { yield* chunks; yield* { [Symbol.asyncIterator]: () => iter }; })());
            return false;
        }
    }
    const body = Buffer.concat(chunks);
    response.body = Readable.from([body]);
    try {
        const err = JSON.parse(body).error;
        if (err?.status !== 'RESOURCE_EXHAUSTED' || /quota|rate.?limit|retryinfo/i.test(JSON.stringify(err))) return false;
        return /capacity|overload|resource exhausted.{0,20}please try again later/i.test(err.message);
    } catch { return false; }
}

function createRoute(resolve = addresses, log = line => console.info(line), now = Date.now) {
    const projects = new Map();
    return async function route(target, arg, send) {
        const url = new URL(target);
        const match = /^\/v1(?:beta1)?\/projects\/([^/]+)\/locations\/global\/publishers\/google\/models\/[^/]+:(?:streamGenerateContent|generateContent)$/.exec(url.pathname);
        if (url.origin !== 'https://' + HOST || !match || arg.method !== 'POST') return send(target, arg);
        const project = match[1];
        const start = now();
        for (const [id, state] of projects) if (state.expires <= start) projects.delete(id);
        const state = projects.get(project) ?? {cooling: new Map(), delay: 0, retryAt: 0};
        if (start < state.retryAt) {
            const seconds = Math.ceil((state.retryAt - start) / 1000);
            return {status: 429, headers: {'content-type': 'application/json', 'retry-after': String(seconds)},
                body: Readable.from([Buffer.from(JSON.stringify({error: {code: 429, status: 'RESOURCE_EXHAUSTED',
                    message: 'US ingress cycle finished; retry in ' + seconds + 's'}}))])};
        }
        state.expires = start + TTL;
        projects.set(project, state);
        const cooling = state.cooling;
        for (const [key, until] of cooling) if (until <= start) cooling.delete(key);
        const used = new Set();
        let last;
        for (const [region, subnet] of REGIONS) {
            arg.signal.throwIfAborted();
            const key = region;
            if (cooling.has(key)) continue;
            let ips;
            try { ips = await resolve(subnet, arg.signal); }
            catch { arg.signal.throwIfAborted(); continue; }
            const ip = ips.find(ip => !used.has(ip) && !cooling.has(ip));
            if (!ip) continue;
            used.add(ip);
            const response = await send(target, {...arg, ingressIp: ip});
            log('[vertex-ingress] ' + region + ' ' + ip + ' status=' + response.status);
            if (response.status !== 429 || response.headers['retry-after'] !== undefined || !await inspect429(response)) {
                if (response.status >= 200 && response.status < 300) state.delay = 0;
                return response;
            }
            last = response;
            const until = now() + TTL;
            state.expires = until;
            cooling.set(key, until);
            cooling.set(ip, until);
        }
        if (last && projects.get(project) === state && REGIONS.every(([name]) => cooling.get(name) > now())) {
            // Detach this cycle so late completions cannot cool the next cycle's candidates.
            const delay = Math.min(60000, (state.delay * 2) || 5000);
            projects.set(project, {cooling: new Map(), delay, retryAt: now() + delay, expires: now() + TTL});
            last.headers = {...last.headers, 'retry-after': String(delay / 1000)};
        }
        if (last) return last;
        if (REGIONS.some(([name]) => cooling.has(name))) {
            return {status: 429, headers: {'content-type': 'application/json'}, body: Readable.from([Buffer.from(JSON.stringify({error: {code: 429, status: 'RESOURCE_EXHAUSTED', message: 'No available US ingress outside cooldown'}}))])};
        }
        throw new Error('Vertex ingress: no US DNS candidate available');
    };
}
module.exports = {createRoute, addresses, REGIONS};
