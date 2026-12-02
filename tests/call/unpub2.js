// Two video tracks taken off one right after the other: alice publishes her camera and a
// screen share (a canvas), bob joins and is subscribed to both, then alice unpublishes the two
// back to back. Bob has to see both go (TrackUnpublished). Repeated TRIALS times, each in a
// room of its own.
//
//   node unpub2.js <ws url> <api key> <api secret>
//
// against a server started with one of run.sh's configurations, for instance
// `../../target/release/musivum-server --config musivum.yaml` and ws://127.0.0.1:39500.
// With rtc 0.21.1 under musivum bob missed one of the two in 4 of 4 trials (2 of 4 with
// TWO_PC=1): a renegotiation made the library forget a simulcast track's streams, so a later
// unpublish did not end it (docs/webrtc-library.md). With 0.21.2, and against LiveKit: none.
//
// TWO_PC=1 joins with two peer connections each (as LiveKit's Swift SDK does), TRIALS (default
// 5), AWAIT=0 starts the second unpublish without waiting for the first, ORDER=screen takes the
// screen share off first. PAGE_PORT (default 39513), CHROME as for run.js.
const crypto = require('crypto');
const fs = require('fs');
const http = require('http');
const path = require('path');
const {execSync} = require('child_process');
const puppeteer = require('puppeteer-core');

const [wsUrl, apiKey, apiSecret] = process.argv.slice(2);
if (!apiSecret) {
  console.error('usage: node unpub2.js <ws url> <api key> <api secret>');
  process.exit(2);
}
const chrome = process.env.CHROME ||
  execSync('command -v google-chrome || command -v chromium || command -v chromium-browser', {shell: '/bin/sh'}).toString().trim();
const pagePort = Number(process.env.PAGE_PORT || 39513);
const trials = Number(process.env.TRIALS || 5);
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

(async () => {
  const pageServer = await servePage();
  const browser = await puppeteer.launch({
    executablePath: chrome,
    headless: true,
    args: ['--use-fake-device-for-media-stream', '--use-fake-ui-for-media-stream', '--autoplay-policy=no-user-gesture-required'],
  });
  const opts = process.env.TWO_PC === '1' ? {singlePeerConnection: false} : {};
  let failed = 0;
  try {
    for (let i = 0; i < trials; i++) {
      const room = 'unpub2-' + crypto.randomBytes(4).toString('hex');
      const alice = await browser.newPage();
      const bob = await browser.newPage();
      for (const p of [alice, bob]) await p.goto(`http://127.0.0.1:${pagePort}/`);
      await alice.evaluate((u, t, o) => window.join(u, t, o), wsUrl, token('alice', room), opts);
      await alice.evaluate(async () => {
        const lp = window.room.localParticipant;
        await lp.setCameraEnabled(true, {resolution: {width: 640, height: 360, frameRate: 15}});
        const canvas = document.createElement('canvas');
        canvas.width = 640; canvas.height = 360;
        const ctx = canvas.getContext('2d');
        setInterval(() => { ctx.fillStyle = `hsl(${Date.now() / 10 % 360} 50% 50%)`; ctx.fillRect(0, 0, 640, 360); }, 66);
        const track = canvas.captureStream(15).getVideoTracks()[0];
        await lp.publishTrack(track, {source: LivekitClient.Track.Source.ScreenShare, name: 'screen'});
      });
      await bob.evaluate((u, t, o) => window.join(u, t, o), wsUrl, token('bob', room), opts);
      const subscribed = await until(async () => {
        const l = await bob.evaluate(() => window.log);
        return l.filter(e => e.event === 'TrackSubscribed' && e.kind === 'video').length >= 2;
      }, 10000);
      if (!subscribed) { console.log(JSON.stringify({trial: i, error: 'bob was not subscribed to both'})); failed++; continue; }

      const t0 = Date.now();
      await alice.evaluate(async (awaitBetween, order) => {
        const lp = window.room.localParticipant;
        const S = LivekitClient.Track.Source;
        const sources = order === 'screen' ? [S.ScreenShare, S.Camera] : [S.Camera, S.ScreenShare];
        const tracks = sources.map(s => lp.getTrackPublication(s).track);
        if (awaitBetween) { for (const t of tracks) await lp.unpublishTrack(t); }
        else await Promise.all(tracks.map(t => lp.unpublishTrack(t)));
      }, process.env.AWAIT !== '0', process.env.ORDER || 'camera');
      const gone = await until(async () => {
        const l = await bob.evaluate(() => window.log);
        const u = l.filter(e => e.event === 'TrackUnpublished').map(e => e.source);
        return u.length >= 2 ? u : null;
      }, 10000);
      const seen = (await bob.evaluate(() => window.log)).filter(e => e.event === 'TrackUnpublished').map(e => e.source);
      const r = {trial: i, room, unpublishedAtBob: seen, ok: !!gone, ms: Date.now() - t0};
      if (!gone) failed++;
      console.log(JSON.stringify(r));
      await Promise.all([alice, bob].map(p => p.evaluate(() => window.room && window.room.disconnect()).catch(() => {})));
      await alice.close(); await bob.close();
    }
  } finally {
    await browser.close();
    pageServer.close();
  }
  console.log(`${failed} of ${trials} trials failed`);
  process.exit(failed ? 1 : 0);
})();
