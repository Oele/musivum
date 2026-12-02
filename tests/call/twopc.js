// Joins with two peer connections each, as LiveKit's Swift, Android and Rust SDKs make them:
// the call of run.js has one, as browsers now do. alice joins and publishes her microphone,
// then bob joins; both use LiveKit's JavaScript SDK with singlePeerConnection off, so that the
// server offers each a subscriber connection (and is the controlling ICE agent on it) beside
// the publisher connection. Repeated TRIALS times, each in a room of its own; for every join
// it writes how long the connect took and the states the two connections reached, and for a
// join that failed, what Chrome's candidate pairs said four seconds in
// (out/twopc-<trial>-<who>.json; with DUMP_ALL=1 for every join).
//
//   node twopc.js <ws url> <api key> <api secret>
//
// against a server started with one of run.sh's configurations, for instance
// `../../target/release/musivum-server --config musivum.yaml` and ws://127.0.0.1:39500 (or
// livekit-server with reference-livekit.yaml): 6 of 6 joins on each, 2026-12-02.
//
// TRIALS (default 20), GAP_MS between alice's join and bob's (default 2000), PAGE_PORT
// (default 39512), CHROME as for run.js. LOOPBACK=1 gives Chrome its loopback candidates
// (`--allow-loopback-in-peer-connection`); on a host whose firewall rewrites loopback
// traffic, half the joins then fail against LiveKit as against musivum, so it is off by
// default, as in Chrome itself.
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const path = require('path');
const {execSync} = require('child_process');
const puppeteer = require('puppeteer-core');

const [wsUrl, apiKey, apiSecret] = process.argv.slice(2);
if (!apiSecret) {
  console.error('usage: node twopc.js <ws url> <api key> <api secret>');
  process.exit(2);
}
const chrome = process.env.CHROME ||
  execSync('command -v google-chrome || command -v chromium || command -v chromium-browser', {shell: '/bin/sh'}).toString().trim();
const pagePort = Number(process.env.PAGE_PORT || 39512);
const trials = Number(process.env.TRIALS || 20);
const gapMs = Number(process.env.GAP_MS || 2000);
const sleep = ms => new Promise(r => setTimeout(r, ms));

function token(identity, room) {
  const b64 = o => Buffer.from(JSON.stringify(o)).toString('base64url');
  const now = Math.floor(Date.now() / 1000);
  const body = b64({alg: 'HS256', typ: 'JWT'}) + '.' + b64({
    iss: apiKey, sub: identity, name: identity, nbf: now - 10, exp: now + 3600,
    video: {room, roomJoin: true, canPublish: true, canSubscribe: true, canPublishData: true},
  });
  return body + '.' + crypto.createHmac('sha256', apiSecret).update(body).digest('base64url');
}

function servePage() {
  const files = {
    '/': ['page.html', 'text/html'],
    '/livekit-client.umd.js': ['node_modules/livekit-client/dist/livekit-client.umd.js', 'text/javascript'],
  };
  const server = http.createServer((req, res) => {
    const f = files[req.url.split('?')[0]];
    if (!f) { res.writeHead(404); res.end(); return; }
    res.writeHead(200, {'content-type': f[1]});
    fs.createReadStream(path.join(__dirname, f[0])).pipe(res);
  });
  return new Promise(resolve => server.listen(pagePort, '127.0.0.1', () => resolve(server)));
}

// Notes the states of every peer connection the page makes, by the order they were made.
const watchConnections = () => {
  window.pcLog = [];
  window.pcs = [];
  const Native = window.RTCPeerConnection;
  window.RTCPeerConnection = function (...args) {
    const pc = new Native(...args);
    const id = window.pcs.push(pc) - 1;
    const t0 = performance.now();
    const note = (what, v) => window.pcLog.push({pc: id, t: Math.round(performance.now() - t0), what, v});
    pc.addEventListener('iceconnectionstatechange', () => note('ice', pc.iceConnectionState));
    pc.addEventListener('connectionstatechange', () => note('conn', pc.connectionState));
    pc.addEventListener('signalingstatechange', () => note('sig', pc.signalingState));
    pc.addEventListener('icecandidate', e => note('cand', e.candidate ? e.candidate.candidate.split(' ').slice(4, 8).join(' ') : 'done'));
    return pc;
  };
  window.RTCPeerConnection.prototype = Native.prototype;
  Object.setPrototypeOf(window.RTCPeerConnection, Native);
};

// What Chrome's candidate pairs say, for each peer connection of the page.
const pairsOfPage = async () => {
  const out = [];
  for (const pc of window.pcs) {
    const stats = await pc.getStats();
    const c = id => { const x = stats.get(id); return x ? `${x.candidateType} ${x.address}:${x.port}` : id; };
    const one = {pairs: []};
    stats.forEach(s => {
      if (s.type === 'candidate-pair') one.pairs.push({local: c(s.localCandidateId), remote: c(s.remoteCandidateId), state: s.state, nominated: s.nominated,
        reqSent: s.requestsSent, respRecv: s.responsesReceived, reqRecv: s.requestsReceived, respSent: s.responsesSent});
      if (s.type === 'transport') {
        const sel = s.selectedCandidatePairId && stats.get(s.selectedCandidatePairId);
        one.transport = {iceState: s.iceState, dtlsState: s.dtlsState, iceRole: s.iceRole, selected: sel && `${c(sel.localCandidateId)} <-> ${c(sel.remoteCandidateId)}`};
      }
    });
    out.push(one);
  }
  return out;
};

(async () => {
  const pageServer = await servePage();
  const browser = await puppeteer.launch({
    executablePath: chrome,
    headless: true,
    args: ['--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream',
      ...(process.env.LOOPBACK === '1' ? ['--allow-loopback-in-peer-connection'] : []), '--autoplay-policy=no-user-gesture-required'],
  });
  const results = [];
  try {
    for (let i = 0; i < trials; i++) {
      const room = 'twopc-' + crypto.randomBytes(4).toString('hex');
      const alice = await browser.newPage();
      const bob = await browser.newPage();
      for (const p of [alice, bob]) { await p.evaluateOnNewDocument(watchConnections); await p.goto(`http://127.0.0.1:${pagePort}/`); }
      const opts = {singlePeerConnection: false};
      const join = async (page, who) => {
        const t0 = Date.now();
        const joining = page.evaluate((u, t, o) => Promise.race([
          window.join(u, t, o, {}),
          new Promise((_, rej) => setTimeout(() => rej(new Error('connect timed out')), 20000)),
        ]), wsUrl, token(who, room), opts).then(() => 'ok', e => e.message.split('\n')[0]);
        // What Chrome's connections say four seconds in, while a stuck one is still open.
        const snapshot = sleep(4000).then(() => page.evaluate(pairsOfPage)).catch(e => String(e));
        const joined = await joining;
        const pcLog = await page.evaluate(() => window.pcLog);
        const states = {};
        for (const e of pcLog) if (e.what === 'conn') states[e.pc] = `${e.v}@${e.t}`;
        const r = {trial: i, who, room, joined, took: Date.now() - t0, states};
        results.push(r);
        console.log(JSON.stringify(r));
        if (joined !== 'ok' || process.env.DUMP_ALL === '1') {
          fs.writeFileSync(`out/twopc-${i}-${who}.json`, JSON.stringify({r, pairs: await snapshot, pcLog, log: await page.evaluate(() => window.log)}, null, 1));
        }
        return joined === 'ok';
      };
      if (await join(alice, 'alice')) {
        await alice.evaluate(() => window.room.localParticipant.setMicrophoneEnabled(true));
        await sleep(gapMs);
        await join(bob, 'bob');
      }
      await Promise.all([alice, bob].map(p => p.evaluate(() => window.room && window.room.disconnect()).catch(() => {})));
      await alice.close(); await bob.close();
      await sleep(500);
    }
  } finally {
    await browser.close();
    pageServer.close();
  }
  const failed = results.filter(r => r.joined !== 'ok').length;
  console.log(`${failed} of ${results.length} joins failed`);
  process.exit(failed ? 1 : 0);
})();
