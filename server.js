// Gore range: раздаёт игру (index.html), пересылает пакеты между игроками (WebSocket)
// и ведёт общий список лобби. Зависимость одна: ws.
const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8787);
const ROOM_TTL = 75000;                 // лобби пропадает, если хост не обновлял его 75 с
const INDEX = path.join(__dirname, 'index.html');
const peers = new Map();                // id участника -> сокет
const rooms = new Map();                // ключ лобби -> {info, ts, ws}

function listRooms() {
  const now = Date.now(), out = [];
  for (const [key, r] of rooms) {
    if (now - r.ts > ROOM_TTL || r.ws.readyState !== 1) { rooms.delete(key); continue; }
    out.push({ key, info: r.info, age: now - r.ts });
  }
  return out;
}

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/rooms') {
    res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    return res.end(JSON.stringify(listRooms()));
  }
  if (url === '/' || url === '/index.html') {
    fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('index.html не найден рядом с server.js'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(data);
    });
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain' }); res.end('Not found');
});

const wss = new WebSocketServer({ server, maxPayload: 4 * 1024 * 1024 });
wss.on('connection', (ws) => {
  let id = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('message', (buf) => {
    let m; try { m = JSON.parse(buf); } catch { return; }
    if (!m || m.t === 'ka') return;
    if (m.t === 'reg') {
      const old = peers.get(m.id);
      if (old && old !== ws && old.readyState === 1) { ws.send(JSON.stringify({ t: 'err', type: 'unavailable-id' })); return; }
      id = m.id; peers.set(id, ws); ws.send(JSON.stringify({ t: 'reg_ok' })); return;
    }
    if (m.t === 'pub' && typeof m.key === 'string' && m.key.length < 80 && m.info) { rooms.set(m.key, { info: m.info, ts: Date.now(), ws }); return; }
    if (m.t === 'unpub' && m.key) { const r = rooms.get(m.key); if (r && r.ws === ws) rooms.delete(m.key); return; }
    if (m.t === 'list') { ws.send(JSON.stringify({ t: 'list', rooms: listRooms() })); return; }
    if (m.to) {
      const t = peers.get(m.to);
      if (t && t.readyState === 1) t.send(JSON.stringify(m));
      else if (m.type === 'open') ws.send(JSON.stringify({ t: 'err', type: 'peer-unavailable', cid: m.cid }));
    }
  });
  ws.on('close', () => {
    if (id && peers.get(id) === ws) peers.delete(id);
    for (const [k, r] of rooms) if (r.ws === ws) rooms.delete(k);
  });
  ws.on('error', () => {});
});

setInterval(() => {
  wss.clients.forEach((ws) => { if (!ws.isAlive) { try { ws.terminate(); } catch {} return; } ws.isAlive = false; try { ws.ping(); } catch {} });
}, 25000);

server.listen(PORT, '0.0.0.0', () => {
  console.log('Gore range server запущен на порту ' + PORT);
  Object.values(os.networkInterfaces()).flat().filter(a => a && a.family === 'IPv4' && !a.internal)
    .forEach(a => console.log('  в локальной сети: http://' + a.address + ':' + PORT + '/'));
});
