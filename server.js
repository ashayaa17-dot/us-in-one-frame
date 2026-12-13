// us, in one frame ♡ — signaling + room state + server-authoritative shutter
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const PUB = fs.existsSync(path.join(__dirname, 'public')) ? path.join(__dirname, 'public') : __dirname;
const PRIVATE = new Set(['/server.js', '/package.json', '/package-lock.json']);
const MIME = { '.html': 'text/html', '.js': 'text/javascript', '.mjs': 'text/javascript', '.css': 'text/css',
  '.wasm': 'application/wasm', '.svg': 'image/svg+xml', '.png': 'image/png', '.json': 'application/json' };

function iceServers() {
  const list = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }];
  if (process.env.TURN_URL) list.push({ urls: process.env.TURN_URL.split(','), username: process.env.TURN_USERNAME, credential: process.env.TURN_CREDENTIAL });
  return list;
}

function handler(req, res) {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/config') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' });
    return res.end(JSON.stringify({ iceServers: iceServers() }));
  }
  if (url.pathname === '/healthz') { res.writeHead(200); return res.end('ok'); }
  let p = path.normalize(decodeURIComponent(url.pathname)).replace(/^(\.\.[/\\])+/, '');
  if (p === '/' || p.startsWith('/r/')) p = '/index.html';
  if (PRIVATE.has(p) || p.startsWith('/node_modules')) { res.writeHead(404); return res.end('not found'); }
  const file = path.join(PUB, p);
  if (!file.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404); return res.end('not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
}

const server = process.env.SSL_KEY && process.env.SSL_CERT
  ? https.createServer({ key: fs.readFileSync(process.env.SSL_KEY), cert: fs.readFileSync(process.env.SSL_CERT) }, handler)
  : http.createServer(handler);

const wss = new WebSocketServer({ server, maxPayload: 12 * 1024 * 1024 });
const rooms = new Map(); // code -> room

const defaultState = () => ({
  mode: 'auto', filter: 'korean', intensity: 0.8, bg: 'white', timer: 3, sound: true, autoMatch: true, layout: 4,
  persons: {
    A: { x: 0.33, y: 0.98, scale: 1, flip: true, adj: { brightness: 0, contrast: 0, saturation: 0, temperature: 0, shadows: 0, highlights: 0 } },
    B: { x: 0.67, y: 0.98, scale: 1, flip: true, adj: { brightness: 0, contrast: 0, saturation: 0, temperature: 0, shadows: 0, highlights: 0 } },
  },
  autoNudge: { A: { dx: 0, dy: 0, ds: 0 }, B: { dx: 0, dy: 0, ds: 0 } },
  spacing: 0,
  bbox: { A: null, B: null }, stats: { A: null, B: null },
});

function newCode() {
  const abc = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let c; do { c = Array.from(crypto.randomBytes(5), b => abc[b % abc.length]).join(''); } while (rooms.has(c));
  return c;
}

function send(ws, msg) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(msg)); }
function broadcast(room, msg, except) { for (const r of ['A', 'B']) if (room.peers[r] && room.peers[r] !== except) send(room.peers[r], msg); }
function presence(room) {
  broadcast(room, { type: 'presence', peers: { A: !!room.peers.A, B: !!room.peers.B }, ready: room.ready, phase: room.capture ? room.capture.phase : 'idle' });
}

function deepMerge(t, s) {
  for (const k in s) {
    if (s[k] && typeof s[k] === 'object' && !Array.isArray(s[k]) && t[k] && typeof t[k] === 'object') deepMerge(t[k], s[k]);
    else t[k] = s[k];
  }
  return t;
}

function cancelCapture(room, reason) {
  if (!room.capture) return;
  clearTimeout(room.capture.timer);
  broadcast(room, { type: 'capture-cancel', shotId: room.capture.shotId, reason });
  room.capture = null;
  presence(room);
}

wss.on('connection', (ws) => {
  let room = null, role = null;

  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }

    if (m.type === 'ping') return send(ws, { type: 'pong', t0: m.t0, ts: Date.now() });

    if (m.type === 'create' || m.type === 'join') {
      if (room) return;
      let code = (m.code || '').toUpperCase().trim();
      if (m.type === 'create') { code = newCode(); rooms.set(code, { code, peers: {}, ready: { A: false, B: false }, state: defaultState(), capture: null, shots: [], shotSeq: 0 }); }
      const r = rooms.get(code);
      if (!r) return send(ws, { type: 'error', error: 'Room not found. Check the code and try again.' });
      // rejoin with the same role if requested and free
      const want = m.role && !r.peers[m.role] ? m.role : (!r.peers.A ? 'A' : !r.peers.B ? 'B' : null);
      if (!want) return send(ws, { type: 'error', error: 'This booth already has two people in it.' });
      room = r; role = want; r.peers[role] = ws; r.ready[role] = false; clearTimeout(r.gc);
      send(ws, { type: 'joined', code, role, state: r.state, shots: r.shots, serverTime: Date.now() });
      const other = role === 'A' ? 'B' : 'A';
      if (r.peers[other]) {
        // A is always the WebRTC offerer
        send(r.peers.A, { type: 'peer-joined' });
        send(r.peers.B, { type: 'peer-joined' });
      }
      return presence(r);
    }
    if (!room) return;
    const other = role === 'A' ? 'B' : 'A';

    switch (m.type) {
      case 'signal': return send(room.peers[other], { type: 'signal', data: m.data });
      case 'ready': room.ready[role] = !!m.ready; return presence(room);
      case 'state': {
        // drop own-person bbox/stats keyed by role only
        if (m.patch.bbox) m.patch.bbox = { [role]: m.patch.bbox[role] };
        if (m.patch.stats) m.patch.stats = { [role]: m.patch.stats[role] };
        deepMerge(room.state, m.patch);
        return broadcast(room, { type: 'state', patch: m.patch, from: role }, ws);
      }
      case 'shutter': {
        if (room.capture) return send(ws, { type: 'notice', text: 'Already counting down ♡' }); // dedupe
        if (!room.peers.A || !room.peers.B) return send(ws, { type: 'notice', text: 'Waiting for your person to join…' });
        if (!room.ready.A || !room.ready.B) return send(ws, { type: 'notice', text: 'Both cameras need to be ready first.' });
        const seconds = [3, 5, 10].includes(room.state.timer) ? room.state.timer : 3;
        const shotId = ++room.shotSeq;
        const captureAt = Date.now() + seconds * 1000 + 250; // small lead for latency
        room.capture = { shotId, phase: 'countdown', captureAt, frames: {}, snapshot: JSON.parse(JSON.stringify(room.state)) };
        // Timeout: both frames must arrive within 10s of the shutter moment
        room.capture.timer = setTimeout(() => cancelCapture(room, 'A camera frame did not arrive in time. Try again ♡'), seconds * 1000 + 10000);
        broadcast(room, { type: 'countdown', shotId, captureAt, seconds, by: role });
        return presence(room);
      }
      case 'frame': {
        const c = room.capture;
        if (!c || c.shotId !== m.shotId || c.frames[role]) return;
        c.frames[role] = { image: m.image, bbox: m.bbox, stats: m.stats, capturedAt: m.capturedAt, segmented: m.segmented };
        if (c.frames.A && c.frames.B) {
          c.phase = 'compositing';
          // A composes the final; same snapshot of state for determinism
          send(room.peers.A, { type: 'compose', shotId: c.shotId, frames: c.frames, state: c.snapshot,
            skewMs: Math.abs(c.frames.A.capturedAt - c.frames.B.capturedAt) });
          broadcast(room, { type: 'compositing', shotId: c.shotId });
        }
        return;
      }
      case 'final': {
        const c = room.capture;
        if (!c || c.shotId !== m.shotId || role !== 'A') return;
        clearTimeout(c.timer);
        const shot = { id: c.shotId, image: m.image, at: Date.now() };
        room.shots.push(shot);
        if (room.shots.length > 12) room.shots.shift();
        broadcast(room, { type: 'photo', shot });
        room.capture = null;
        return presence(room);
      }
      case 'retake': { room.shots = room.shots.filter(s => s.id !== m.id); return broadcast(room, { type: 'shots', shots: room.shots }); }
      case 'clear-shots': { room.shots = []; return broadcast(room, { type: 'shots', shots: room.shots }); }
    }
  });

  ws.on('close', () => {
    if (!room || room.peers[role] !== ws) return;
    delete room.peers[role]; room.ready[role] = false;
    if (room.capture) cancelCapture(room, 'Your person disconnected during the shot. Capture cancelled.');
    broadcast(room, { type: 'peer-left', role });
    presence(room);
    if (!room.peers.A && !room.peers.B) { const r = room; r.gc = setTimeout(() => rooms.delete(r.code), 30 * 60 * 1000); }
  });
});

// Self-host the MediaPipe model: fetch it once at startup so phones load it from our own origin.
const MODEL_SRC = 'https://storage.googleapis.com/mediapipe-models/image_segmenter/selfie_segmenter/float16/latest/selfie_segmenter.tflite';
const MODEL_DST = path.join(PUB, 'models', 'selfie_segmenter.tflite');
function fetchModel(url = MODEL_SRC, hops = 0) {
  if (fs.existsSync(MODEL_DST) && fs.statSync(MODEL_DST).size > 100000) return;
  fs.mkdirSync(path.dirname(MODEL_DST), { recursive: true });
  https.get(url, res => {
    if (res.statusCode >= 300 && res.statusCode < 400 && res.headers.location && hops < 5) return fetchModel(res.headers.location, hops + 1);
    if (res.statusCode !== 200) return console.warn('model download failed:', res.statusCode, '(clients will try Google directly)');
    const tmp = MODEL_DST + '.part'; const f = fs.createWriteStream(tmp);
    res.pipe(f); f.on('finish', () => { f.close(); if (fs.statSync(tmp).size > 100000) { fs.renameSync(tmp, MODEL_DST); console.log('segmentation model ready'); } else fs.unlinkSync(tmp); });
  }).on('error', e => console.warn('model download error:', e.message, '(clients will try Google directly)'));
}
fetchModel();

// keepalive so proxies don't drop idle sockets
setInterval(() => wss.clients.forEach(c => { try { c.ping(); } catch {} }), 25000);

server.listen(PORT, () => console.log(`us, in one frame ♡ listening on ${process.env.SSL_KEY ? 'https' : 'http'}://localhost:${PORT}`));
