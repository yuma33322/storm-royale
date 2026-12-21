// STORM ROYALE 用サーバー: ゲーム配信、パーティ通信、フレンドAPI
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const DATA_FILE = path.join(DATA_DIR, 'storm-royale-data.json');
const ONLINE_TTL = 45 * 1000;
const INVITE_TTL = 5 * 60 * 1000;
const rooms = new Map();
const onlineUsers = new Map();
let nextId = 1;

function loadDb() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    if (fs.existsSync(DATA_FILE)) {
      const parsed = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
      return {
        users: parsed.users && typeof parsed.users === 'object' ? parsed.users : {},
        requests: Array.isArray(parsed.requests) ? parsed.requests : [],
        invites: Array.isArray(parsed.invites) ? parsed.invites : []
      };
    }
  } catch (err) {
    console.error('フレンドデータの読み込みに失敗:', err.message);
  }
  return { users: {}, requests: [], invites: [] };
}

let db = loadDb();

function saveDb() {
  try {
    fs.mkdirSync(DATA_DIR, { recursive: true });
    const tmp = DATA_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(db), 'utf8');
    fs.renameSync(tmp, DATA_FILE);
  } catch (err) {
    console.error('フレンドデータの保存に失敗:', err.message);
    throw err;
  }
}

function json(res, status, value) {
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store'
  });
  res.end(JSON.stringify(value));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (body.length > 16 * 1024) {
        reject(new Error('リクエストが大きすぎます'));
        req.destroy();
      }
    });
    req.on('end', () => {
      if (!body) return resolve({});
      try { resolve(JSON.parse(body)); }
      catch (_) { reject(new Error('JSON形式が正しくありません')); }
    });
    req.on('error', reject);
  });
}

function publicUser(userId) {
  const user = db.users[userId];
  if (!user) return null;
  return {
    id: user.id,
    name: user.name,
    online: isOnline(user.id)
  };
}

function isOnline(userId) {
  const entry = onlineUsers.get(userId);
  if (!entry) return false;
  if (entry.expiresAt < Date.now()) {
    onlineUsers.delete(userId);
    return false;
  }
  return true;
}

function authUser(req) {
  const header = String(req.headers.authorization || '');
  const token = header.startsWith('Bearer ') ? header.slice(7) : '';
  if (!token) return null;
  const hash = crypto.createHash('sha256').update(token).digest('hex');
  return Object.values(db.users).find(user => user.tokenHash === hash) || null;
}

function addFriend(a, b) {
  const ua = db.users[a], ub = db.users[b];
  if (!ua || !ub) return;
  ua.friends = Array.isArray(ua.friends) ? ua.friends : [];
  ub.friends = Array.isArray(ub.friends) ? ub.friends : [];
  if (!ua.friends.includes(b)) ua.friends.push(b);
  if (!ub.friends.includes(a)) ub.friends.push(a);
}

function pruneExpired() {
  const now = Date.now();
  db.invites = db.invites.filter(invite => invite.expiresAt > now);
  for (const [id, entry] of onlineUsers) {
    if (entry.expiresAt <= now) onlineUsers.delete(id);
  }
}
setInterval(pruneExpired, 30 * 1000).unref();

async function handleApi(req, res, url) {
  try {
    const method = req.method || 'GET';
    const route = url.pathname;
    if (method === 'POST' && route === '/api/register') {
      const body = await readBody(req);
      const name = String(body.name || 'Player').trim().replace(/[<>]/g, '').slice(0, 16) || 'Player';
      let id;
      do { id = 'SR-' + crypto.randomBytes(3).toString('hex').toUpperCase(); }
      while (db.users[id]);
      const token = crypto.randomBytes(32).toString('hex');
      db.users[id] = {
        id, name, tokenHash: crypto.createHash('sha256').update(token).digest('hex'),
        friends: [], createdAt: Date.now()
      };
      saveDb();
      onlineUsers.set(id, { expiresAt: Date.now() + ONLINE_TTL });
      return json(res, 201, { id, name, token });
    }

    const user = authUser(req);
    if (!user) return json(res, 401, { error: 'プレイヤー認証が必要です。ページを再読み込みしてください。' });

    if (method === 'POST' && route === '/api/heartbeat') {
      onlineUsers.set(user.id, { expiresAt: Date.now() + ONLINE_TTL });
      return json(res, 200, { ok: true });
    }

    if (method === 'GET' && route === '/api/me') {
      return json(res, 200, { user: publicUser(user.id) });
    }

    if (method === 'GET' && route === '/api/friends') {
      pruneExpired();
      const friends = (user.friends || []).map(publicUser).filter(Boolean);
      const incoming = db.requests.filter(item => item.to === user.id).map(item => ({
        id: item.id, from: item.from, fromName: db.users[item.from]?.name || 'Player'
      }));
      const outgoing = db.requests.filter(item => item.from === user.id).map(item => ({
        id: item.id, to: item.to, toName: db.users[item.to]?.name || 'Player'
      }));
      return json(res, 200, { friends, incoming, outgoing });
    }

    if (method === 'GET' && route === '/api/search') {
      const q = String(url.searchParams.get('q') || '').trim().toLowerCase();
      if (q.length < 2) return json(res, 200, { results: [] });
      const friends = new Set(user.friends || []);
      const results = Object.values(db.users)
        .filter(candidate => candidate.id !== user.id && !friends.has(candidate.id))
        .filter(candidate => candidate.id.toLowerCase() === q || candidate.name.toLowerCase().includes(q))
        .slice(0, 12).map(candidate => publicUser(candidate.id));
      return json(res, 200, { results });
    }

    if (method === 'POST' && route === '/api/friends/request') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      const target = db.users[targetId];
      if (!target || targetId === user.id) return json(res, 404, { error: 'プレイヤーが見つかりません。' });
      if ((user.friends || []).includes(targetId)) return json(res, 409, { error: '既にフレンドです。' });
      const reverse = db.requests.find(item => item.from === targetId && item.to === user.id);
      if (reverse) {
        addFriend(user.id, targetId);
        db.requests = db.requests.filter(item => item.id !== reverse.id);
        saveDb();
        return json(res, 200, { ok: true, accepted: true });
      }
      if (db.requests.some(item => item.from === user.id && item.to === targetId))
        return json(res, 409, { error: '申請済みです。' });
      db.requests.push({ id: crypto.randomBytes(8).toString('hex'), from: user.id, to: targetId, createdAt: Date.now() });
      saveDb();
      return json(res, 201, { ok: true });
    }

    if (method === 'POST' && route === '/api/friends/respond') {
      const body = await readBody(req);
      const request = db.requests.find(item => item.id === body.requestId && item.to === user.id);
      if (!request) return json(res, 404, { error: '申請が見つかりません。' });
      if (body.accept) addFriend(user.id, request.from);
      db.requests = db.requests.filter(item => item.id !== request.id);
      saveDb();
      return json(res, 200, { ok: true });
    }

    if (method === 'POST' && route === '/api/friends/remove') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      user.friends = (user.friends || []).filter(id => id !== targetId);
      if (db.users[targetId]) db.users[targetId].friends = (db.users[targetId].friends || []).filter(id => id !== user.id);
      saveDb();
      return json(res, 200, { ok: true });
    }

    if (method === 'POST' && route === '/api/invites') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      const code = String(body.code || '').toLowerCase().replace(/[^a-z0-9]/g, '');
      if (!(user.friends || []).includes(targetId)) return json(res, 403, { error: 'フレンドにのみ招待できます。' });
      if (!/^[a-z0-9]{4,16}$/.test(code)) return json(res, 400, { error: 'パーティコードが正しくありません。' });
      db.invites = db.invites.filter(item => !(item.from === user.id && item.to === targetId));
      db.invites.push({
        id: crypto.randomBytes(8).toString('hex'), from: user.id, to: targetId, code,
        createdAt: Date.now(), expiresAt: Date.now() + INVITE_TTL
      });
      saveDb();
      return json(res, 201, { ok: true });
    }

    if (method === 'GET' && route === '/api/invites') {
      pruneExpired();
      const invites = db.invites.filter(item => item.to === user.id).map(item => ({
        id: item.id, from: item.from, fromName: db.users[item.from]?.name || 'Player',
        code: item.code, createdAt: item.createdAt
      }));
      return json(res, 200, { invites });
    }

    if (method === 'POST' && route === '/api/invites/respond') {
      const body = await readBody(req);
      const invite = db.invites.find(item => item.id === body.inviteId && item.to === user.id && item.expiresAt > Date.now());
      if (!invite) return json(res, 404, { error: '招待の有効期限が切れています。' });
      const code = body.accept ? invite.code : null;
      db.invites = db.invites.filter(item => item.id !== invite.id);
      saveDb();
      return json(res, 200, { ok: true, code });
    }

    return json(res, 404, { error: 'APIが見つかりません。' });
  } catch (err) {
    console.error('API error:', err.message);
    return json(res, 500, { error: 'サーバーでエラーが発生しました。' });
  }
}

const srv = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/healthz') { res.end('ok'); return; }
  if (url.pathname.startsWith('/api/')) {
    handleApi(req, res, url);
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
});

const wss = new WebSocketServer({ server: srv, maxPayload: 8192 });

function broadcast(name) {
  const room = rooms.get(name);
  if (!room) return;
  const list = [...room].map(([id, client]) => ({ peer: id, presence: client.pres }));
  const msg = JSON.stringify({ t: 'peers', list });
  for (const [, client] of room) if (client.ws.readyState === 1) client.ws.send(msg);
}

wss.on('connection', ws => {
  const id = 'p' + (nextId++);
  let room = null;
  ws.send(JSON.stringify({ t: 'hello', id }));

  function leave() {
    if (!room) return;
    const current = rooms.get(room);
    if (current) {
      current.delete(id);
      if (current.size === 0) rooms.delete(room);
      else broadcast(room);
    }
    room = null;
  }

  ws.on('message', message => {
    let data;
    try { data = JSON.parse(message); } catch (_) { return; }
    if (data.t === 'join' && typeof data.name === 'string' && /^[a-z0-9][a-z0-9_.-]{0,47}$/.test(data.name)) {
      leave();
      let current = rooms.get(data.name);
      if (!current) { current = new Map(); rooms.set(data.name, current); }
      if (current.size >= 8) return;
      room = data.name;
      current.set(id, { ws, pres: {} });
      broadcast(room);
    } else if (data.t === 'pres' && room && data.patch && typeof data.patch === 'object' && !Array.isArray(data.patch)) {
      const current = rooms.get(room);
      const client = current && current.get(id);
      if (!client) return;
      for (const key of Object.keys(data.patch)) {
        if (data.patch[key] === null) delete client.pres[key];
        else client.pres[key] = data.patch[key];
      }
      broadcast(room);
    }
  });

  ws.on('close', leave);
  ws.on('error', () => {});
});

srv.listen(PORT, () => console.log('listening on', PORT));
