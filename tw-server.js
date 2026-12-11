/**
 * Tornado Workers — gerçek multiplayer WebSocket sunucusu (ÜCRETSİZ self-host)
 * npm i ws && node tw-server.js
 * Deploy: Fly.io / Render / Railway free tier → Ayarlar'da wss://adresin
 */
const http = require('http');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 8080;

/** code -> { meta, clients: Map(ws -> {u, role}) } */
const rooms = new Map();
/** online presence */
const online = new Map(); // u -> { status, code, t }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({
    ok: true,
    name: 'TornadoWorkers',
    rooms: [...rooms.entries()].map(([code, r]) => ({
      code, name: r.meta.name, max: r.meta.max, pub: r.meta.pub, n: r.clients.size, host: r.meta.host
    })),
    online: online.size
  }));
});

const wss = new WebSocketServer({ server });

function roomList() {
  return [...rooms.entries()].filter(([, r]) => r.meta.pub).map(([code, r]) => ({
    code, name: r.meta.name, max: r.meta.max, pub: true, n: r.clients.size, host: r.meta.host
  }));
}
function presenceList() {
  const now = Date.now();
  for (const [u, p] of online) if (now - p.t > 120000) online.delete(u);
  return [...online.entries()].map(([u, p]) => ({ u, status: p.status, code: p.code || '' }));
}
function broadcastRoom(code, data, except) {
  const r = rooms.get(code);
  if (!r) return;
  const raw = JSON.stringify(data);
  for (const [c] of r.clients) if (c !== except && c.readyState === 1) c.send(raw);
}
function broadcastAll(data) {
  const raw = JSON.stringify(data);
  for (const c of wss.clients) if (c.readyState === 1) c.send(raw);
}

wss.on('connection', (ws) => {
  ws.room = null;
  ws.user = null;
  ws.send(JSON.stringify({ t: 'hello', m: 'TornadoWorkers multiplayer' }));
  ws.send(JSON.stringify({ t: 'room_list', rooms: roomList() }));
  ws.send(JSON.stringify({ t: 'presence', list: presenceList() }));

  ws.on('message', (buf) => {
    let m; try { m = JSON.parse(String(buf)); } catch { return; }

    if (m.t === 'presence_set') {
      ws.user = m.u || ws.user;
      online.set(ws.user, { status: m.status || 'online', code: m.code || '', t: Date.now() });
      broadcastAll({ t: 'presence', list: presenceList() });
      return;
    }

    if (m.t === 'room_create') {
      const code = String(m.code || '').toUpperCase().slice(0, 8);
      if (!code) return;
      rooms.set(code, {
        meta: { name: m.name || 'Sunucu', max: m.max || 8, pub: !!m.pub, host: m.u || 'Host', cfg: m.cfg || {} },
        clients: new Map()
      });
      ws.room = code; ws.user = m.u || 'Host';
      rooms.get(code).clients.set(ws, { u: ws.user, host: true });
      online.set(ws.user, { status: 'host', code, t: Date.now() });
      ws.send(JSON.stringify({ t: 'room_ok', code, n: 1 }));
      broadcastAll({ t: 'room_list', rooms: roomList() });
      broadcastAll({ t: 'presence', list: presenceList() });
      return;
    }

    if (m.t === 'room_join' || m.t === 'join_req') {
      const code = String(m.code || '').toUpperCase().slice(0, 8);
      const r = rooms.get(code);
      if (!r) { ws.send(JSON.stringify({ t: 'err', m: 'Oda bulunamadı' })); return; }
      if (r.clients.size >= (r.meta.max || 8)) { ws.send(JSON.stringify({ t: 'err', m: 'Sunucu dolu' })); return; }
      ws.room = code; ws.user = m.u || 'Oyuncu';
      r.clients.set(ws, { u: ws.user, role: m.role || 'cit' });
      online.set(ws.user, { status: 'play', code, t: Date.now() });
      ws.send(JSON.stringify({ t: 'room_ok', code, n: r.clients.size }));
      // host'a ilet
      broadcastRoom(code, m, null);
      broadcastAll({ t: 'room_list', rooms: roomList() });
      broadcastAll({ t: 'presence', list: presenceList() });
      return;
    }

    // Oda içi: h2c, c2h, chat, cmd, kick, pause, close
    if (ws.room && rooms.has(ws.room)) {
      if (m.t === 'close') {
        broadcastRoom(ws.room, m);
        for (const [c] of rooms.get(ws.room).clients) try { c.close(); } catch {}
        rooms.delete(ws.room);
        broadcastAll({ t: 'room_list', rooms: roomList() });
        return;
      }
      // h2c targeted
      if (m.t === 'h2c' && m.to) {
        const r = rooms.get(ws.room);
        for (const [c, info] of r.clients) {
          if (info.u === m.to && c.readyState === 1) c.send(JSON.stringify(m));
        }
        // also broadcast generic state to all clients if no target issues - host sends without to for all
        return;
      }
      if (m.t === 'h2c' && !m.to) {
        broadcastRoom(ws.room, m, ws); // state to everyone except host
        return;
      }
      broadcastRoom(ws.room, m, m.t === 'c2h' ? null : ws);
      return;
    }
  });

  ws.on('close', () => {
    if (ws.user) online.delete(ws.user);
    if (ws.room && rooms.has(ws.room)) {
      rooms.get(ws.room).clients.delete(ws);
      if (rooms.get(ws.room).clients.size === 0) rooms.delete(ws.room);
      else broadcastRoom(ws.room, { t: 'chat', code: ws.room, u: '[SRV]', tx: (ws.user || '?') + ' çıktı' });
    }
    broadcastAll({ t: 'presence', list: presenceList() });
    broadcastAll({ t: 'room_list', rooms: roomList() });
  });
});

server.listen(PORT, () => console.log('TornadoWorkers MP on :' + PORT));
