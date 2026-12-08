// Two participants who both publish, each with one peer connection: alice joins and publishes
// her microphone, then bob joins and publishes his. Each has to be subscribed to the other's
// audio and receive it. Then (SECOND, default camera) alice publishes a camera, then bob does,
// and each has to decode the other's video while the audio keeps flowing both ways. Any failed
// setRemoteDescription or setLocalDescription, and any page error, console message or SDK log
// about an incompatible direction or a failed negotiation, counts as a failure. Repeated
// TRIALS times, each in a room of its own.
//
//   node twopub.js <ws url> <api key> <api secret>
//
// against a server started with one of run.sh's configurations, for instance
// `../../target/release/musivum-server --config musivum.yaml` and ws://127.0.0.1:39500.
// The case is one of LiveKit's Swift SDK (2.21.0, one peer connection): to subscribe alice to
// bob's audio the server put the track on the transceiver of alice's connection that received
// her own microphone, made it sendrecv, and answered sendrecv to her sendonly offer: "Failed to
// set remote answer sdp: Incompatible receive direction", and no new media after that.
// LiveKit's JavaScript SDK puts three audio and three video sections, recvonly, into its first
// offer, and the server uses those first, so the call goes well; PLACEHOLDERS=0 leaves them out
// (as the SDK does under React Native), and it adds sections only when the server asks for them.
// With PLACEHOLDERS=0, musivum at 4054e46 failed 5 of 5 trials that way (alice, and bob too
// after alice's reconnect); LiveKit and musivum without PLACEHOLDERS=0: none, 2026-12-08. With
// pion's rule for reusing a transceiver in third_party/rtc (its MUSIVUM.md): none of 5, with
// SECOND=screen none of 3, with TWO_PC=1 none of 3.
//
// TRIALS (default 5), SECOND=camera, screen (a canvas) or none, PLACEHOLDERS=0 as above, TWO_PC=1
// joins with two peer connections each, LOOPBACK=1 as for twopc.js, PAGE_PORT (default 39514),
// CHROME as for run.js. A failed trial writes the descriptions alice's and bob's connections
// set, and what was logged, to out/twopub-<trial>.json (DUMP_ALL=1: every trial).
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const path = require('path');
const {execSync} = require('child_process');
const puppeteer = require('puppeteer-core');

const [wsUrl, apiKey, apiSecret] = process.argv.slice(2);
if (!apiSecret) {
  console.error('usage: node twopub.js <ws url> <api key> <api secret>');
  process.exit(2);
}
const chrome = process.env.CHROME ||
  execSync('command -v google-chrome || command -v chromium || command -v chromium-browser', {shell: '/bin/sh'}).toString().trim();
const pagePort = Number(process.env.PAGE_PORT || 39514);
const trials = Number(process.env.TRIALS || 5);
const second = process.env.SECOND || 'camera';
const placeholders = process.env.PLACEHOLDERS !== '0';
const sleep = ms => new Promise(r => setTimeout(r, ms));
// What a console message or SDK log has to say to count as a failure.
const suspect = /Incompatible|setRemoteDescription|setLocalDescription|negotiat/i;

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

async function until(fn, ms, step = 100) {
  const end = Date.now() + ms;
  let last;
  while (Date.now() < end) {
    last = await fn();
    if (last) return last;
    await sleep(step);
  }
  return last;
}

// Notes every description a peer connection of the page is given or makes, by the order the
// connections were made: its type, its sections (mid, kind, direction) and whether it was
// taken; the SDP itself goes to window.sdpFull.
const watchDescriptions = () => {
  window.sdpLog = [];
  window.sdpFull = [];
  const ids = new WeakMap();
  let next = 0;
  const idOf = pc => { if (!ids.has(pc)) ids.set(pc, next++); return ids.get(pc); };
  const sections = sdp => (sdp || '').split(/\r?\nm=/).slice(1).map(m => {
    const kind = m.split(' ')[0];
    const mid = (m.match(/\r?\na=mid:(\S+)/) || [])[1];
    const dir = (m.match(/\r?\na=(sendrecv|sendonly|recvonly|inactive)/) || [])[1] || (kind === 'application' ? '' : 'sendrecv');
    return `${mid}:${kind}${dir ? ':' + dir : ''}`;
  });
  const t0 = performance.now();
  for (const [method, side] of [['setRemoteDescription', 'remote'], ['setLocalDescription', 'local']]) {
    const native = RTCPeerConnection.prototype[method];
    RTCPeerConnection.prototype[method] = function (desc, ...rest) {
      const pc = this;
      const note = {pc: idOf(pc), t: Math.round(performance.now() - t0), side};
      return native.call(pc, desc, ...rest).then(v => {
        const d = side === 'local' ? pc.localDescription : desc;
        window.sdpLog.push({...note, type: d && d.type, sections: sections(d && d.sdp)});
        window.sdpFull.push({...note, type: d && d.type, sdp: d && d.sdp});
        return v;
      }, e => {
        window.sdpLog.push({...note, type: desc && desc.type, sections: sections(desc && desc.sdp), error: String(e && e.message || e)});
        window.sdpFull.push({...note, type: desc && desc.type, sdp: desc && desc.sdp, error: String(e && e.message || e)});
        throw e;
      });
    };
  }
};

// Leaves out the recvonly sections LiveKit's JavaScript SDK puts into its first offer.
const withoutPlaceholders = () => {
  const room = new LivekitClient.Room();
  const proto = Object.getPrototypeOf(room.engine);
  if (typeof proto.applyInitialPublisherLayout !== 'function') throw new Error('the SDK has no applyInitialPublisherLayout');
  proto.applyInitialPublisherLayout = function (negotiated) { this.createDataChannels(negotiated); };
};

(async () => {
  fs.mkdirSync(path.join(__dirname, 'out'), {recursive: true});
  const pageServer = await servePage();
  const browser = await puppeteer.launch({
    executablePath: chrome,
    headless: true,
    args: ['--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream',
      ...(process.env.LOOPBACK === '1' ? ['--allow-loopback-in-peer-connection'] : []), '--autoplay-policy=no-user-gesture-required'],
  });
  // Without adaptive stream: only one of the two pages is visible, and the hidden one's video
  // would be paused.
  const opts = {adaptiveStream: false, ...(process.env.TWO_PC === '1' ? {singlePeerConnection: false} : {})};
  let failed = 0;
  try {
    for (let i = 0; i < trials; i++) {
      const room = 'twopub-' + crypto.randomBytes(4).toString('hex');
      const alice = await browser.newPage();
      const bob = await browser.newPage();
      const errors = [];
      const t0 = Date.now();
      const pages = [['alice', alice], ['bob', bob]];
      for (const [who, p] of pages) {
        p.on('pageerror', e => { if (suspect.test(e.message)) errors.push({who, text: 'page error: ' + e.message}); });
        p.on('console', m => { if (suspect.test(m.text())) errors.push({who, text: `console ${m.type()}: ${m.text()}`}); });
        await p.evaluateOnNewDocument(watchDescriptions);
        await p.goto(`http://127.0.0.1:${pagePort}/`);
        await p.evaluate(() => {
          window.sdkLog = [];
          LivekitClient.setLogExtension((level, msg, ctx) => {
            if (level < LivekitClient.LogLevel.warn) return;
            let c = '';
            try { c = JSON.stringify(ctx, (k, v) => v instanceof Error ? v.message : v); } catch (e) { c = String(ctx); }
            const err = ctx && (ctx.error || (ctx.fields && ctx.fields.error));
            window.sdkLog.push({t: Math.round(performance.now()), level, msg: String(msg), error: err ? String(err.message || err) : '', ctx: c});
          });
        });
        if (!placeholders) await p.evaluate(withoutPlaceholders);
      }
      const steps = {}, at = {};
      const check = (name, ok) => { steps[name] = !!ok; return !!ok; };
      const logOf = p => p.evaluate(() => window.log);
      const subscribedTo = async (p, identity, kind) => (await logOf(p)).some(e => e.event === 'TrackSubscribed' && e.identity === identity && e.kind === kind);
      // Whether the page's inbound media of one kind grows by `n` packets (or frames, for video).
      const receiving = async (p, kind, n, ms) => {
        const count = async () => (await p.evaluate(k => window.inbound(k), kind))
          .reduce((s, x) => s + (kind === 'video' ? x.framesDecoded || 0 : x.packetsReceived || 0), 0);
        const base = await count();
        return !!await until(async () => (await count()) - base >= n, ms, 250);
      };

      const publishVideo = (p, what) => p.evaluate(async what => {
        const lp = window.room.localParticipant;
        if (what === 'camera') { await lp.setCameraEnabled(true, {resolution: {width: 640, height: 360, frameRate: 15}}); return; }
        const canvas = document.createElement('canvas');
        canvas.width = 640; canvas.height = 360;
        const ctx = canvas.getContext('2d');
        setInterval(() => { ctx.fillStyle = `hsl(${Date.now() / 10 % 360} 50% 50%)`; ctx.fillRect(0, 0, 640, 360); }, 66);
        const track = canvas.captureStream(15).getVideoTracks()[0];
        await lp.publishTrack(track, {source: LivekitClient.Track.Source.ScreenShare, name: 'screen'});
      }, what);

      // A step that fails does not end the trial: what the later ones do is part of the picture.
      const run = async () => {
        await alice.evaluate((u, t, o) => window.join(u, t, o), wsUrl, token('alice', room), opts);
        await alice.evaluate(() => window.room.localParticipant.setMicrophoneEnabled(true));
        at.bob = Date.now() - t0;
        await bob.evaluate((u, t, o) => window.join(u, t, o), wsUrl, token('bob', room), opts);
        await bob.evaluate(() => window.room.localParticipant.setMicrophoneEnabled(true));
        const [bs, as] = await Promise.all([until(() => subscribedTo(bob, 'alice', 'audio'), 10000), until(() => subscribedTo(alice, 'bob', 'audio'), 10000)]);
        check('bob subscribed to alice', bs);
        check('alice subscribed to bob', as);
        const [a, b] = await Promise.all([as && receiving(alice, 'audio', 25, 10000), bs && receiving(bob, 'audio', 25, 10000)]);
        check('alice receives bob', a);
        check('bob receives alice', b);
        if (second === 'none') return;

        // The next renegotiation: alice publishes video, then bob does.
        at[second] = Date.now() - t0;
        await publishVideo(alice, second);
        const vs = check(`bob subscribed to alice's ${second}`, await until(() => subscribedTo(bob, 'alice', 'video'), 10000));
        at.bobCamera = Date.now() - t0;
        await publishVideo(bob, 'camera');
        const ws = check('alice subscribed to bob\'s camera', await until(() => subscribedTo(alice, 'bob', 'video'), 10000));
        const [v, w, a2, b2] = await Promise.all([vs && receiving(bob, 'video', 30, 15000), ws && receiving(alice, 'video', 30, 15000),
          as && receiving(alice, 'audio', 25, 10000), bs && receiving(bob, 'audio', 25, 10000)]);
        check(`bob decodes alice's ${second}`, v);
        check('alice decodes bob\'s camera', w);
        check('alice still receives bob', a2);
        check('bob still receives alice', b2);
      };
      let broke;
      try {
        await run();
      } catch (e) {
        broke = e.message.split('\n')[0];
      }
      await sleep(1000);

      const sdp = {}, sdk = {}, events = {};
      for (const [who, p] of pages) {
        sdp[who] = await p.evaluate(() => window.sdpLog).catch(() => []);
        sdk[who] = await p.evaluate(() => window.sdkLog).catch(() => []);
        events[who] = await logOf(p).catch(() => []);
        for (const e of sdp[who]) if (e.error) errors.push({who, t: e.t, text: `${e.side} ${e.type}: ${e.error}`});
        for (const e of sdk[who]) if (suspect.test(e.msg + ' ' + e.ctx)) errors.push({who, t: e.t, text: `sdk: ${e.msg}${e.error ? ': ' + e.error : ''}`, ctx: e.ctx});
      }
      const reconnects = Object.fromEntries(pages.map(([who]) => [who, events[who].filter(e => /Reconnect/.test(e.event)).map(e => e.event)]));
      const ok = !broke && Object.values(steps).every(v => v) && errors.length === 0;
      if (!ok) failed++;
      // In the line: each message once, shortened; whole in the file.
      const short = [...new Set(errors.map(e => `${e.who} ${e.text.split('\n')[0].slice(0, 160)}`))];
      const r = {trial: i, room, ok, ...(broke ? {broke} : {}), steps, at, errors: short, reconnects};
      console.log(JSON.stringify(r));
      if (!ok || process.env.DUMP_ALL === '1') {
        const full = {};
        const inbound = {};
        for (const [who, p] of pages) {
          full[who] = await p.evaluate(() => window.sdpFull).catch(() => []);
          inbound[who] = await p.evaluate(async () => ({visibility: document.visibilityState, audio: await window.inbound('audio'), video: await window.inbound('video')})).catch(e => String(e));
        }
        fs.writeFileSync(path.join(__dirname, 'out', `twopub-${i}.json`), JSON.stringify({r, errors, inbound, sdp, sdk, events, full}, null, 1));
      }
      await Promise.all(pages.map(([, p]) => p.evaluate(() => window.room && window.room.disconnect()).catch(() => {})));
      await alice.close(); await bob.close();
    }
  } finally {
    await browser.close();
    pageServer.close();
  }
  console.log(`${failed} of ${trials} trials failed`);
  process.exit(failed ? 1 : 0);
})();
