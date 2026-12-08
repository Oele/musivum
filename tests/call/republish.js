// A camera published again on one peer connection that already receives other participants'
// tracks. Bob joins and publishes his microphone and camera, then alice and cas join and
// publish theirs, so that the sections bob's connection receives them in come after his own.
// Alice and cas have to decode bob's camera. Then bob unpublishes his camera and publishes a
// new one, and alice and cas both have to decode the new camera. Any failed
// setRemoteDescription or setLocalDescription, and any page error, console message or SDK log
// about an incompatible direction or a failed negotiation, counts as a failure; so does, with
// SERVER_LOG, a "could not find codec for webrtc receiver" in the server's log. Repeated
// TRIALS times, each in a room of its own.
//
//   node republish.js <ws url> <api key> <api secret>
//
// against a server started with one of run.sh's configurations, for instance
// `../../target/release/musivum-server --config musivum.yaml` and ws://127.0.0.1:39500.
// The case is one of LiveKit's Swift SDK (2.21.0, one peer connection): it stops the
// transceiver of a track it unpublishes, and libwebrtc then puts the next new transceiver into
// that m-line, with a new mid, ahead of the sections the server added to send the others'
// tracks (JSEP 5.2.2, recycling an m-line). Its video sections list H264 before VP8, while the
// track it announces is VP8. The server has to find that section as a new one of the offer and
// put the track's codec first in its answer; musivum before upstream's 0d762b4
// (livekit/livekit#5122) looked only behind the last answered section of the kind, so it
// answered H264 and logged "could not find codec for webrtc receiver ... mime=H264", then
// "unbound buffer overflowing, dropping packets", and nobody received the new camera.
// LiveKit's JavaScript SDK does neither, so bob's page does both (SWIFT=1, the default): its
// RTCPeerConnection.removeTrack stops the sender's transceiver after removing the track, and
// each video transceiver it makes gets codec preferences with H264 first (the SDK sets none).
// All three join as the Swift SDK does, without the recvonly sections the JavaScript SDK puts
// into its first offer (twopub.js's PLACEHOLDERS=0). Each trial checks that bob's offer has
// the new camera in a recycled m-line (a new mid where the old camera was, with sections after
// it) and H264 first there, and that the old camera's section was not reused; a trial where it
// does not fails as not reproducing the case.
// Results, 2026-12-08, Chrome 158: with SWIFT=1 every trial had the case (the old camera's
// section, mid 2 at position 2 of 7, stopped and rejected; the new camera in mid 7 at position
// 2, ahead of the four sections that receive alice and cas, H264 first). musivum at 7fe5f7d
// answered H264 there and logged "could not find codec for webrtc receiver" once per simulcast
// layer (no "unbound buffer overflowing" in the 11 s a trial lasts after that); alice and
// cas were never subscribed to the new camera: 3 of 3 trials failed. At
// 769cfa1, with upstream's 0d762b4 ported, it answered VP8 and both decoded the new camera:
// none of 3. SWIFT=0 (the new camera in a section of its own at the end, VP8 first):
// none of 3 against either. TWO_PC=1 against 7fe5f7d (the recycled section is the last of the
// publishing connection there): none of 2.
//
// TRIALS (default 3), SWIFT=0 leaves bob's page as the SDK makes it, TWO_PC=1 joins with two
// peer connections each, SERVER_LOG=<file> the server's log, whose new lines each trial counts
// codec warnings in, LOOPBACK=1 as for twopc.js, PAGE_PORT (default 39515), CHROME as for
// run.js. A failed trial writes the descriptions the three connections set, and what was
// logged, to out/republish-<trial>.json (DUMP_ALL=1: every trial).
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const path = require('path');
const {execSync} = require('child_process');
const puppeteer = require('puppeteer-core');

const [wsUrl, apiKey, apiSecret] = process.argv.slice(2);
if (!apiSecret) {
  console.error('usage: node republish.js <ws url> <api key> <api secret>');
  process.exit(2);
}
const chrome = process.env.CHROME ||
  execSync('command -v google-chrome || command -v chromium || command -v chromium-browser', {shell: '/bin/sh'}).toString().trim();
const pagePort = Number(process.env.PAGE_PORT || 39515);
const trials = Number(process.env.TRIALS || 3);
const swift = process.env.SWIFT !== '0';
const twoPc = process.env.TWO_PC === '1';
const serverLog = process.env.SERVER_LOG;
const sleep = ms => new Promise(r => setTimeout(r, ms));
// What a console message or SDK log has to say to count as a failure.
const suspect = /Incompatible|setRemoteDescription|setLocalDescription|negotiat/i;
// What the server's log says when the answer let the client send a codec the track lacks.
const serverWarnings = {codec: /could not find codec for webrtc receiver/, overflow: /unbound buffer overflowing/};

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

// The lines a log file got since `from` (a byte offset), and its new length.
function logSince(file, from) {
  try {
    const size = fs.statSync(file).size;
    if (size <= from) return {text: '', size};
    const fd = fs.openSync(file, 'r');
    const buf = Buffer.alloc(size - from);
    fs.readSync(fd, buf, 0, buf.length, from);
    fs.closeSync(fd);
    return {text: buf.toString(), size};
  } catch (e) {
    return {text: '', size: from};
  }
}

// Notes every description a peer connection of the page is given or makes, by the order the
// connections were made: its type, its sections (mid, kind, direction) and whether it was
// taken; the SDP itself goes to window.sdpFull. As in twopub.js.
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

// What LiveKit's Swift SDK does differently, for bob's page: removeTrack stops the sender's
// transceiver afterwards (Transport.swift's releaseTransceiver), and video sections offer H264
// first (the order of its default encoder and decoder factories). setCodecPreferences puts
// H264 first in whatever it is given; addTransceiver gives each video transceiver the
// receiver's codecs that way, as the JavaScript SDK sets no preferences. window.swift notes
// the mid, kind and position of each transceiver stopped.
const emulateSwift = () => {
  window.swift = {stopped: []};
  const h264First = codecs => [...codecs.filter(c => /\/h264$/i.test(c.mimeType)), ...codecs.filter(c => !/\/h264$/i.test(c.mimeType))];
  const mids = pc => ((pc.currentLocalDescription || {}).sdp || '').split(/\r?\nm=/).slice(1).map(m => (m.match(/\r?\na=mid:(\S+)/) || [])[1]);
  const setPrefs = RTCRtpTransceiver.prototype.setCodecPreferences;
  RTCRtpTransceiver.prototype.setCodecPreferences = function (codecs) { return setPrefs.call(this, h264First(codecs)); };
  const addTransceiver = RTCPeerConnection.prototype.addTransceiver;
  RTCPeerConnection.prototype.addTransceiver = function (trackOrKind, init) {
    const t = addTransceiver.call(this, trackOrKind, init);
    if ((typeof trackOrKind === 'string' ? trackOrKind : trackOrKind.kind) === 'video') {
      t.setCodecPreferences(RTCRtpReceiver.getCapabilities('video').codecs);
    }
    return t;
  };
  const removeTrack = RTCPeerConnection.prototype.removeTrack;
  RTCPeerConnection.prototype.removeTrack = function (sender) {
    const t = this.getTransceivers().find(t => t.sender === sender);
    const r = removeTrack.call(this, sender);
    if (t && t.currentDirection !== 'stopped') {
      window.swift.stopped.push({mid: t.mid, kind: t.receiver.track.kind, index: mids(this).indexOf(t.mid)});
      t.stop();
    }
    return r;
  };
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
  // Without adaptive stream: only one of the pages is visible, and the hidden ones' video would
  // be paused.
  const opts = {adaptiveStream: false, ...(twoPc ? {singlePeerConnection: false} : {})};
  let failed = 0, notReproduced = 0;
  let logAt = serverLog ? logSince(serverLog, 0).size : 0;
  try {
    for (let i = 0; i < trials; i++) {
      const room = 'republish-' + crypto.randomBytes(4).toString('hex');
      const pages = [];
      const errors = [];
      const t0 = Date.now();
      for (const who of ['bob', 'alice', 'cas']) {
        const p = await browser.newPage();
        pages.push([who, p]);
        p.on('pageerror', e => { if (suspect.test(e.message)) errors.push({who, text: 'page error: ' + e.message}); });
        p.on('console', m => { if (suspect.test(m.text())) errors.push({who, text: `console ${m.type()}: ${m.text()}`}); });
        await p.evaluateOnNewDocument(watchDescriptions);
        if (who === 'bob' && swift) await p.evaluateOnNewDocument(emulateSwift);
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
        await p.evaluate(withoutPlaceholders);
      }
      const page = Object.fromEntries(pages);
      const {bob, alice, cas} = page;
      if (swift && !await bob.evaluate(() => RTCRtpReceiver.getCapabilities('video').codecs.some(c => /\/h264$/i.test(c.mimeType)))) {
        throw new Error('this browser receives no H264: bob\'s offers cannot list it first');
      }
      const steps = {}, at = {};
      const check = (name, ok) => { steps[name] = !!ok; return !!ok; };
      const logOf = p => p.evaluate(() => window.log);

      // A remote participant's camera as `p` receives it: the publication's track sid, whether
      // it is subscribed, and the frames its receiver decoded, with their codec and size.
      const cameraAt = (p, identity) => p.evaluate(async identity => {
        const rp = [...window.room.remoteParticipants.values()].find(x => x.identity === identity);
        const pub = rp && rp.getTrackPublication(LivekitClient.Track.Source.Camera);
        if (!pub) return null;
        const out = {sid: pub.trackSid, subscribed: pub.isSubscribed, frames: 0};
        const receiver = pub.track && pub.track.receiver;
        if (receiver) {
          const stats = await receiver.getStats();
          stats.forEach(s => {
            if (s.type !== 'inbound-rtp' || s.kind !== 'video') return;
            out.frames += s.framesDecoded || 0;
            const codec = s.codecId && stats.get(s.codecId);
            if (codec) out.codec = codec.mimeType;
            if (s.frameWidth) out.size = `${s.frameWidth}x${s.frameHeight}`;
          });
        }
        return out;
      }, identity);
      // Waits until `p` is subscribed to `identity`'s camera with a track sid other than
      // `notSid`, then whether its receiver decodes `n` more frames within `ms`.
      const decodes = async (p, identity, notSid, n, ms) => {
        const sub = await until(async () => { const c = await cameraAt(p, identity); return c && c.sid !== notSid && c.subscribed ? c : null; }, 10000, 250);
        if (!sub) return {subscribed: false, last: await cameraAt(p, identity).catch(() => null)};
        const base = sub.frames;
        const got = await until(async () => { const c = await cameraAt(p, identity); return c && c.sid === sub.sid && c.frames - base >= n ? c : null; }, ms, 250);
        return {subscribed: true, decoding: !!got, last: got || await cameraAt(p, identity)};
      };
      const publishCamera = p => p.evaluate(() => window.room.localParticipant.setCameraEnabled(true, {resolution: {width: 640, height: 360, frameRate: 15}}));
      const publishMic = p => p.evaluate(() => window.room.localParticipant.setMicrophoneEnabled(true));
      const bobCameraSid = () => bob.evaluate(() => { const pub = window.room.localParticipant.getTrackPublication(LivekitClient.Track.Source.Camera); return pub && pub.trackSid; });

      // What bob's offer and the server's answer say about bob's camera's section: its mid, its
      // position among the sections, the first codec of each, and the mids the offer has.
      const bobCameraSection = () => bob.evaluate(() => {
        const pub = window.room.localParticipant.getTrackPublication(LivekitClient.Track.Source.Camera);
        const sender = pub && pub.track && pub.track.sender;
        const pcm = window.room.engine.pcManager;
        const t = sender && pcm.publisher.getTransceivers().find(t => t.sender === sender);
        if (!t || !t.mid) return null;
        const pc = pcm.publisher._pc;
        const local = pc ? pc.currentLocalDescription : null;
        const remote = pc ? pc.currentRemoteDescription : null;
        const parse = sdp => (sdp || '').split(/\r?\nm=/).slice(1).map(m => ({mid: (m.match(/\r?\na=mid:(\S+)/) || [])[1], m}));
        const first = m => {
          const pt = m.split(/\r?\n/)[0].split(' ')[3];
          return (m.match(new RegExp(`\\r?\\na=rtpmap:${pt} ([^/\\s]+)`)) || [])[1];
        };
        const off = parse(local && local.sdp), ans = parse(remote && remote.sdp);
        const index = off.findIndex(s => s.mid === t.mid);
        if (index < 0) return {mid: t.mid, negotiated: false};
        const a = ans.find(s => s.mid === t.mid);
        return {mid: t.mid, index, sections: off.map(s => s.mid), offerFirst: first(off[index].m), answerFirst: a && first(a.m), negotiated: true};
      });

      // A step that fails does not end the trial: what the later ones do is part of the picture.
      let section = {}, oldSid, stopped;
      const run = async () => {
        await bob.evaluate((u, t, o) => window.join(u, t, o), wsUrl, token('bob', room), opts);
        await publishMic(bob);
        await publishCamera(bob);
        oldSid = await bobCameraSid();
        for (const who of ['alice', 'cas']) {
          at[who] = Date.now() - t0;
          await page[who].evaluate((u, t, o) => window.join(u, t, o), wsUrl, token(who, room), opts);
          await publishMic(page[who]);
          await publishCamera(page[who]);
        }
        const first = await Promise.all([decodes(alice, 'bob', null, 30, 15000), decodes(cas, 'bob', null, 30, 15000),
          decodes(bob, 'alice', null, 30, 15000), decodes(bob, 'cas', null, 30, 15000)]);
        check('alice decodes bob\'s camera', first[0].decoding);
        check('cas decodes bob\'s camera', first[1].decoding);
        check('bob decodes alice\'s camera', first[2].decoding);
        check('bob decodes cas\'s camera', first[3].decoding);
        section.before = await bobCameraSection();

        // Bob takes his camera off, and once alice and cas have seen it go, publishes a new one.
        at.unpublish = Date.now() - t0;
        await bob.evaluate(() => window.unpublishCamera());
        const gone = async p => (await logOf(p)).some(e => e.event === 'TrackUnpublished' && e.identity === 'bob' && e.source === 'camera');
        check('alice and cas see bob\'s camera go', await until(async () => await gone(alice) && await gone(cas), 10000));
        await sleep(1000);
        at.republish = Date.now() - t0;
        await publishCamera(bob);
        const newSid = await bobCameraSid();
        check('bob\'s new camera has a track sid of its own', newSid && newSid !== oldSid);
        section.after = await until(async () => { const s = await bobCameraSection(); return s && s.negotiated && s.answerFirst ? s : null; }, 10000, 250);
        stopped = await bob.evaluate(() => window.swift && window.swift.stopped);
        const again = await Promise.all([decodes(alice, 'bob', oldSid, 30, 15000), decodes(cas, 'bob', oldSid, 30, 15000)]);
        section.alice = again[0].last; section.cas = again[1].last;
        check('alice subscribed to bob\'s new camera', again[0].subscribed);
        check('cas subscribed to bob\'s new camera', again[1].subscribed);
        check('alice decodes bob\'s new camera', again[0].decoding);
        check('cas decodes bob\'s new camera', again[1].decoding);
      };
      let broke;
      try {
        await run();
      } catch (e) {
        broke = e.message.split('\n')[0];
      }
      await sleep(1000);

      // Whether this was the Swift SDK's case: bob's old camera section stopped, the new one in
      // a recycled m-line (another mid at the old one's position, with sections after it) and
      // H264 first in the offer. With two connections bob's publishing one has no sections
      // after his own: there it is noted, not required.
      let reproduced;
      if (swift) {
        const old = (stopped || []).find(s => s.kind === 'video');
        const s = section.after;
        reproduced = !!(old && s && s.negotiated && s.mid !== old.mid && s.index === old.index &&
          s.index < s.sections.length - 1 && !s.sections.includes(old.mid) && s.offerFirst === 'H264');
        section.old = old;
        if (!reproduced && !twoPc) notReproduced++;
      }

      const sdp = {}, sdk = {}, events = {};
      for (const [who, p] of pages) {
        sdp[who] = await p.evaluate(() => window.sdpLog).catch(() => []);
        sdk[who] = await p.evaluate(() => window.sdkLog).catch(() => []);
        events[who] = await logOf(p).catch(() => []);
        for (const e of sdp[who]) if (e.error) errors.push({who, t: e.t, text: `${e.side} ${e.type}: ${e.error}`});
        for (const e of sdk[who]) if (suspect.test(e.msg + ' ' + e.ctx)) errors.push({who, t: e.t, text: `sdk: ${e.msg}${e.error ? ': ' + e.error : ''}`, ctx: e.ctx});
      }
      let server;
      if (serverLog) {
        const {text, size} = logSince(serverLog, logAt);
        logAt = size;
        const lines = text.split('\n');
        server = Object.fromEntries(Object.entries(serverWarnings).map(([k, re]) => [k, lines.filter(l => re.test(l)).length]));
        if (server.codec) errors.push({who: 'server', text: `${server.codec} times "could not find codec for webrtc receiver"`});
      }
      const reconnects = Object.fromEntries(pages.map(([who]) => [who, events[who].filter(e => /Reconnect/.test(e.event)).map(e => e.event)]));
      const ok = !broke && Object.values(steps).every(v => v) && errors.length === 0 && (twoPc || reproduced !== false);
      if (!ok) failed++;
      // In the line: each message once, shortened; whole in the file.
      const short = [...new Set(errors.map(e => `${e.who} ${e.text.split('\n')[0].slice(0, 160)}`))];
      const r = {trial: i, room, ok, ...(swift ? {reproduced} : {}), ...(broke ? {broke} : {}), steps, at, section, ...(server ? {server} : {}), errors: short, reconnects};
      console.log(JSON.stringify(r));
      if (!ok || process.env.DUMP_ALL === '1') {
        const full = {};
        const inbound = {};
        for (const [who, p] of pages) {
          full[who] = await p.evaluate(() => window.sdpFull).catch(() => []);
          inbound[who] = await p.evaluate(async () => ({visibility: document.visibilityState, video: await window.inbound('video')})).catch(e => String(e));
        }
        fs.writeFileSync(path.join(__dirname, 'out', `republish-${i}.json`), JSON.stringify({r, errors, inbound, sdp, sdk, events, full}, null, 1));
      }
      await Promise.all(pages.map(([, p]) => p.evaluate(() => window.room && window.room.disconnect()).catch(() => {})));
      for (const [, p] of pages) await p.close();
    }
  } finally {
    await browser.close();
    pageServer.close();
  }
  console.log(`${failed} of ${trials} trials failed${swift && !twoPc ? `, ${notReproduced} of them without the Swift SDK's case` : ''}`);
  process.exit(failed ? 1 : 0);
})();
