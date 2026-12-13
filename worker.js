// us, in one frame ♡ — Cloudflare Worker: static site + one Durable Object per photobooth room.
import { DurableObject } from 'cloudflare:workers';

const ABC = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const newCode = () => Array.from(crypto.getRandomValues(new Uint8Array(5)), b => ABC[b % ABC.length]).join('');

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/config') {
      const ice = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }];
      if (env.TURN_URL) ice.push({ urls: env.TURN_URL.split(','), username: env.TURN_USERNAME, credential: env.TURN_CREDENTIAL });
      // Cloudflare Realtime TURN: short-lived credentials so phones on strict mobile networks can still connect
      if (env.TURN_KEY_ID && env.TURN_KEY_API_TOKEN) {
        try {
          const r = await fetch(`https://rtc.live.cloudflare.com/v1/turn/keys/${env.TURN_KEY_ID}/credentials/generate-ice-servers`, {
            method: 'POST', headers: { Authorization: `Bearer ${env.TURN_KEY_API_TOKEN}`, 'Content-Type': 'application/json' }, body: JSON.stringify({ ttl: 86400 }) });
          if (r.ok) { const j = await r.json(); const list = Array.isArray(j.iceServers) ? j.iceServers : [j.iceServers]; ice.push(...list.filter(Boolean)); }
          else console.log('TURN credential error', r.status, await r.text());
        } catch (e) { console.log('TURN fetch failed', e); }
      }
      return Response.json({ iceServers: ice, turn: ice.length > 1 }, { headers: { 'Cache-Control': 'no-store' } });
    }
    if (url.pathname === '/ws') {
      if (req.headers.get('Upgrade') !== 'websocket') return new Response('expected websocket', { status: 426 });
      let code = (url.searchParams.get('code') || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6);
      const create = !code;
      if (create) code = newCode();
      const stub = env.ROOM.get(env.ROOM.idFromName(code));
      const fwd = new URL(req.url); fwd.searchParams.set('code', code); fwd.searchParams.set('create', create ? '1' : '0');
      return stub.fetch(new Request(fwd, req));
    }
    return env.ASSETS.fetch(req);
  },
};

const defaultState = () => ({
  mode: 'auto', filter: 'korean', intensity: 0.8, bg: 'white', timer: 3, sound: true, autoMatch: true, layout: 4,
  persons: {
    A: { x: 0.33, y: 0.98, scale: 1, flip: true, adj: { brightness: 0, contrast: 0, saturation: 0, temperature: 0, shadows: 0, highlights: 0 } },
    B: { x: 0.67, y: 0.98, scale: 1, flip: true, adj: { brightness: 0, contrast: 0, saturation: 0, temperature: 0, shadows: 0, highlights: 0 } },
  },
  autoNudge: { A: { dx: 0, dy: 0, ds: 0 }, B: { dx: 0, dy: 0, ds: 0 } },
  spacing: 0, bbox: { A: null, B: null }, stats: { A: null, B: null },
});
function deepMerge(t, s) {
  for (const k in s) {
    if (s[k] && typeof s[k] === 'object' && !Array.isArray(s[k]) && t[k] && typeof t[k] === 'object') deepMerge(t[k], s[k]);
    else t[k] = s[k];
  }
  return t;
}

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.peers = {}; this.ready = { A: false, B: false }; this.state = null;
    this.capture = null; this.shots = []; this.shotSeq = 0; this.code = null;
  }

  async fetch(req) {
    const url = new URL(req.url);
    const create = url.searchParams.get('create') === '1';
    this.code = url.searchParams.get('code');
    const pair = new WebSocketPair(); const [client, ws] = Object.values(pair);
    ws.accept();
    const existed = await this.ctx.storage.get('created');
    if (create) { if (!existed) await this.ctx.storage.put('created', Date.now()); }
    else if (!existed) { this.send(ws, { type: 'error', error: 'Room not found. Check the code and try again.' }); ws.close(1000); return new Response(null, { status: 101, webSocket: client }); }
    if (!this.state) this.state = defaultState();
    let role = null;
    ws.addEventListener('message', e => { try { role = this.onMessage(ws, role, JSON.parse(e.data)) ?? role; } catch (err) { console.log('msg error', err); } });
    const close = () => this.onClose(ws, role);
    ws.addEventListener('close', close); ws.addEventListener('error', close);
    return new Response(null, { status: 101, webSocket: client });
  }

  send(ws, msg) { try { ws.send(JSON.stringify(msg)); } catch {} }
  broadcast(msg, except) { for (const r of ['A', 'B']) if (this.peers[r] && this.peers[r] !== except) this.send(this.peers[r], msg); }
  presence() { this.broadcast({ type: 'presence', peers: { A: !!this.peers.A, B: !!this.peers.B }, ready: this.ready, phase: this.capture ? this.capture.phase : 'idle' }); }
  cancelCapture(reason) {
    if (!this.capture) return;
    clearTimeout(this.capture.timer);
    this.broadcast({ type: 'capture-cancel', shotId: this.capture.shotId, reason });
    this.capture = null; this.presence();
  }

  onMessage(ws, role, m) {
    if (m.type === 'ping') return this.send(ws, { type: 'pong', t0: m.t0, ts: Date.now() });
    if (m.type === 'create' || m.type === 'join') {
      if (role) return;
      const want = m.role && !this.peers[m.role] ? m.role : (!this.peers.A ? 'A' : !this.peers.B ? 'B' : null);
      if (!want) { this.send(ws, { type: 'error', error: 'This booth already has two people in it.' }); return; }
      this.peers[want] = ws; this.ready[want] = false;
      this.send(ws, { type: 'joined', code: this.code, role: want, state: this.state, shots: [], serverTime: Date.now() });
      for (const s of this.shots) this.send(ws, { type: 'photo-sync', shot: s }); // one message per photo (size limits)
      const other = want === 'A' ? 'B' : 'A';
      if (this.peers[other]) { this.send(this.peers.A, { type: 'peer-joined' }); this.send(this.peers.B, { type: 'peer-joined' }); }
      this.presence();
      return want;
    }
    if (!role) return;
    const other = role === 'A' ? 'B' : 'A';
    switch (m.type) {
      case 'signal': return this.peers[other] && this.send(this.peers[other], { type: 'signal', data: m.data });
      case 'ready': this.ready[role] = !!m.ready; return this.presence();
      case 'state': {
        if (m.patch.bbox) m.patch.bbox = { [role]: m.patch.bbox[role] };
        if (m.patch.stats) m.patch.stats = { [role]: m.patch.stats[role] };
        deepMerge(this.state, m.patch);
        return this.broadcast({ type: 'state', patch: m.patch, from: role }, ws);
      }
      case 'shutter': {
        if (this.capture) return this.send(ws, { type: 'notice', text: 'Already counting down ♡' });
        if (!this.peers.A || !this.peers.B) return this.send(ws, { type: 'notice', text: 'Waiting for your person to join…' });
        if (!this.ready.A || !this.ready.B) return this.send(ws, { type: 'notice', text: 'Both cameras need to be ready first.' });
        const seconds = [3, 5, 10].includes(this.state.timer) ? this.state.timer : 3;
        const shotId = ++this.shotSeq, captureAt = Date.now() + seconds * 1000 + 250;
        this.capture = { shotId, phase: 'countdown', captureAt, frames: {}, snapshot: JSON.parse(JSON.stringify(this.state)) };
        this.capture.timer = setTimeout(() => this.cancelCapture('A camera frame did not arrive in time. Try again ♡'), seconds * 1000 + 12000);
        this.broadcast({ type: 'countdown', shotId, captureAt, seconds, by: role });
        return this.presence();
      }
      case 'frame': {
        const c = this.capture;
        if (!c || c.shotId !== m.shotId || c.frames[role]) return;
        c.frames[role] = { image: m.image, bbox: m.bbox, capturedAt: m.capturedAt, segmented: m.segmented };
        if (c.frames.A && c.frames.B) {
          c.phase = 'compositing';
          // send each frame separately to keep every WebSocket message small
          for (const r of ['A', 'B']) this.send(this.peers.A, { type: 'compose-frame', shotId: c.shotId, role: r, frame: c.frames[r] });
          this.send(this.peers.A, { type: 'compose', shotId: c.shotId, state: c.snapshot, skewMs: Math.abs(c.frames.A.capturedAt - c.frames.B.capturedAt) });
          this.broadcast({ type: 'compositing', shotId: c.shotId });
        }
        return;
      }
      case 'final': {
        const c = this.capture;
        if (!c || c.shotId !== m.shotId || role !== 'A') return;
        clearTimeout(c.timer);
        const shot = { id: c.shotId, image: m.image, at: Date.now() };
        this.shots.push(shot); if (this.shots.length > 12) this.shots.shift();
        this.broadcast({ type: 'photo', shot });
        this.capture = null; return this.presence();
      }
      case 'retake': this.shots = this.shots.filter(s => s.id !== m.id); return this.broadcast({ type: 'shots-remove', ids: [m.id] });
      case 'clear-shots': { const ids = this.shots.map(s => s.id); this.shots = []; return this.broadcast({ type: 'shots-remove', ids }); }
    }
  }

  onClose(ws, role) {
    if (!role || this.peers[role] !== ws) return;
    delete this.peers[role]; this.ready[role] = false;
    if (this.capture) this.cancelCapture('Your person disconnected during the shot. Capture cancelled.');
    this.broadcast({ type: 'peer-left', role });
    this.presence();
  }
}
