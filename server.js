// STORM ROYALE 用サーバー: ゲームのページを配り、パーティの通信を中継します
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;

const srv = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.end('ok'); return; }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
});

const wss = new WebSocketServer({ server: srv, maxPayload: 8192 });
const rooms = new Map();
let nextId = 1;

function broadcast(name) {
  const r = rooms.get(name);
  if (!r) return;
  const list = [...r].map(([id, c]) => ({ peer: id, presence: c.pres }));
  const msg = JSON.stringify({ t: 'peers', list });
  for (const [, c] of r) if (c.ws.readyState === 1) c.ws.send(msg);
}

wss.on('connection', ws => {
  const id = 'p' + (nextId++);
  let room = null;
  ws.send(JSON.stringify({ t: 'hello', id }));

  function leave() {
    if (!room) return;
    const r = rooms.get(room);
    if (r) {
      r.delete(id);
      if (r.size === 0) rooms.delete(room); else broadcast(room);
    }
    room = null;
  }

  ws.on('message', m => {
    let d;
    try { d = JSON.parse(m); } catch (e) { return; }
    if (d.t === 'join' && typeof d.name === 'string' && /^[a-z0-9][a-z0-9_.-]{0,47}$/.test(d.name)) {
      leave();
      let r = rooms.get(d.name);
      if (!r) { r = new Map(); rooms.set(d.name, r); }
      if (r.size >= 8) return;
      room = d.name;
      r.set(id, { ws, pres: {} });
      broadcast(room);
    } else if (d.t === 'pres' && room && d.patch && typeof d.patch === 'object') {
      const c = rooms.get(room).get(id);
      for (const k in d.patch) {
        if (d.patch[k] === null) delete c.pres[k]; else c.pres[k] = d.patch[k];
      }
      broadcast(room);
    }
  });
  ws.on('close', leave);
  ws.on('error', () => {});
});

srv.listen(PORT, () => console.log('listening on', PORT));
