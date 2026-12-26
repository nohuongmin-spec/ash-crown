// 재의 왕관 온라인 서버: 게임 페이지를 보여 주고, 같은 방에 있는 사람들의 상태를 서로 전달합니다.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000, MAX_ROOM = 16, MAX_ROOMS = 500, MAX_RATE = 40; // 방 인원, 방 개수, 1초당 받는 메시지 수
const PAGE = [path.join(__dirname, 'index.html'), path.join(__dirname, 'public', 'index.html')].find(f => fs.existsSync(f)) || path.join(__dirname, 'index.html');

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url !== '/' && url !== '/index.html') { res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('없는 페이지입니다'); }
  fs.readFile(PAGE, (err, body) => { if (err) { res.writeHead(500); return res.end('index.html 파일이 없습니다'); } res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' }); res.end(body); });
});

const rooms = new Map(); // 방 이름 -> Map(id -> { ws, state })
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 32 * 1024 });
const send = (ws, m) => { if (ws.readyState === 1 && ws.bufferedAmount < 512 * 1024) ws.send(typeof m === 'string' ? m : JSON.stringify(m)); };
const cleanRoom = v => String(v || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 24) || 'ash-crown';

wss.on('connection', ws => {
  const id = crypto.randomBytes(8).toString('hex'); let name = null, count = 0, since = Date.now(); ws.alive = true;
  const leave = () => { const r = rooms.get(name); if (!r) return; r.delete(id); if (!r.size) rooms.delete(name); else for (const q of r.values()) send(q.ws, { t: 'left', p: id }); name = null; };
  ws.on('pong', () => { ws.alive = true; }); ws.on('close', leave); ws.on('error', () => ws.terminate());
  ws.on('message', raw => {
    const now = Date.now(); if (now - since > 1000) { since = now; count = 0; } if (++count > MAX_RATE) return;
    let m; try { m = JSON.parse(raw); } catch { return; } if (!m || typeof m !== 'object') return;
    if (m.t === 'join') { leave(); const n = cleanRoom(m.room); let r = rooms.get(n); if (!r && rooms.size >= MAX_ROOMS || r && r.size >= MAX_ROOM) return send(ws, { t: 'full' }); if (!r) rooms.set(n, r = new Map()); name = n;
      send(ws, { t: 'hello', id, room: n, peers: [...r].filter(([, q]) => q.state).map(([p, q]) => ({ p, d: q.state })) }); r.set(id, { ws, state: null }); return; }
    if (m.t === 's' && name && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) { const r = rooms.get(name), me = r?.get(id); if (!me) return; me.state = m.d; const out = JSON.stringify({ t: 's', p: id, d: m.d }); for (const [p, q] of r) if (p !== id) send(q.ws, out); }
  });
});
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 20000); // 끊긴 사람 정리
server.listen(PORT, () => console.log(`재의 왕관 서버가 켜졌습니다: http://localhost:${PORT}`));
