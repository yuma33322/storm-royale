// STORM ROYALE 用サーバー: ゲーム配信、パーティ通信、Supabase フレンドAPI
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const SUPABASE_URL = (process.env.SUPABASE_URL || '').replace(/\/+$/, '');
const SUPABASE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || '';
const ONLINE_TTL = 45 * 1000;
const INVITE_TTL = 5 * 60 * 1000;
const ADMIN_SESSION_TTL = 30 * 60 * 1000;
const ADMIN_LOGIN_WINDOW = 15 * 60 * 1000;
const adminSessions = new Map();
const adminLoginAttempts = new Map();
const rooms = new Map();
const onlineUsers = new Map();
let nextId = 1;

function json(res, status, value) {
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(value));
}
function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => {
      body += chunk;
      if (body.length > 16 * 1024) { reject(new Error('リクエストが大きすぎます')); req.destroy(); }
    });
    req.on('end', () => {
      if (!body) return resolve({});
      try { resolve(JSON.parse(body)); } catch (_) { reject(new Error('JSON形式が正しくありません')); }
    });
    req.on('error', reject);
  });
}
async function dbRequest(table, options = {}) {
  if (!SUPABASE_URL || !SUPABASE_KEY) throw new Error('Supabase環境変数が設定されていません');
  const query = options.query ? '?' + options.query : '';
  const response = await fetch(SUPABASE_URL + '/rest/v1/' + table + query, {
    method: options.method || 'GET',
    headers: {
      apikey: SUPABASE_KEY,
      Authorization: 'Bearer ' + SUPABASE_KEY,
      'Content-Type': 'application/json',
      Prefer: options.prefer || 'return=representation'
    },
    body: options.body === undefined ? undefined : JSON.stringify(options.body)
  });
  const raw = await response.text();
  let data = null;
  try { data = raw ? JSON.parse(raw) : null; } catch (_) { data = raw; }
  if (!response.ok) {
    console.error('Supabase error:', response.status, data);
    const err = new Error(data && data.message ? data.message : 'データベースへの接続に失敗しました');
    err.status = response.status;
    throw err;
  }
  return data;
}
function q(params) { return new URLSearchParams(params).toString(); }
function isOnline(id) {
  const entry = onlineUsers.get(id);
  if (!entry) return false;
  if (entry.expiresAt < Date.now()) { onlineUsers.delete(id); return false; }
  return true;
}
function publicUser(user) {
  return user ? { id: user.id, name: user.name, online: isOnline(user.id) } : null;
}
async function authUser(req) {
  const header = String(req.headers.authorization || '');
  const token = header.startsWith('Bearer ') ? header.slice(7) : '';
  if (!token) return null;
  const hash = crypto.createHash('sha256').update(token).digest('hex');
  const rows = await dbRequest('sr_players', { query: q({ select: 'id,name,token_hash', token_hash: 'eq.' + hash, limit: '1' }) });
  return rows && rows[0] ? rows[0] : null;
}
function clientIp(req) {
  return String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || 'unknown').split(',')[0].trim().slice(0, 128);
}
function secretsEqual(actual, expected) {
  const a = Buffer.from(String(actual || ''));
  const b = Buffer.from(String(expected || ''));
  return a.length === b.length && a.length > 0 && crypto.timingSafeEqual(a, b);
}
function getAdminSession(req) {
  const header = String(req.headers.authorization || '');
  const token = header.startsWith('Bearer ') ? header.slice(7) : '';
  if (!token) return null;
  const session = adminSessions.get(token);
  if (!session) return null;
  if (session.expiresAt <= Date.now()) {
    adminSessions.delete(token);
    return null;
  }
  session.expiresAt = Date.now() + ADMIN_SESSION_TTL;
  return session;
}
async function getPlayers(ids) {
  const unique = [...new Set(ids)].filter(Boolean);
  if (!unique.length) return [];
  return dbRequest('sr_players', { query: q({ select: 'id,name', id: 'in.(' + unique.join(',') + ')' }) });
}
async function removeExpiredInvites() {
  await dbRequest('sr_party_invites', {
    method: 'DELETE',
    query: q({ expires_at: 'lt.' + new Date().toISOString() }),
    prefer: 'return=minimal'
  });
}
setInterval(() => {
  const now = Date.now();
  for (const [id, entry] of onlineUsers) if (entry.expiresAt <= now) onlineUsers.delete(id);
  for (const [token, session] of adminSessions) if (session.expiresAt <= now) adminSessions.delete(token);
  for (const [ip, attempt] of adminLoginAttempts) if (attempt.resetAt <= now) adminLoginAttempts.delete(ip);
  removeExpiredInvites().catch(err => console.error('招待期限の整理に失敗:', err.message));
}, 30 * 1000).unref();

async function handleApi(req, res, url) {
  try {
    const method = req.method || 'GET';
    const route = url.pathname;

    if (method === 'POST' && route === '/api/register') {
      const body = await readBody(req);
      const name = String(body.name || 'Player').trim().replace(/[<>]/g, '').slice(0, 16) || 'Player';
      let id;
      for (let attempt = 0; attempt < 5; attempt++) {
        id = 'SR-' + crypto.randomBytes(3).toString('hex').toUpperCase();
        const found = await dbRequest('sr_players', { query: q({ select: 'id', id: 'eq.' + id, limit: '1' }) });
        if (!found.length) break;
      }
      const token = crypto.randomBytes(32).toString('hex');
      const tokenHash = crypto.createHash('sha256').update(token).digest('hex');
      await dbRequest('sr_players', { method: 'POST', body: { id, name, token_hash: tokenHash } });
      onlineUsers.set(id, { expiresAt: Date.now() + ONLINE_TTL });
      return json(res, 201, { id, name, token });
    }

    if (method === 'POST' && route === '/api/admin/login') {
      const configuredPassword = process.env.STORM_ADMIN_PASSWORD || '';
      if (!configuredPassword) {
        return json(res, 503, { error: '管理者パスワードがサーバーに設定されていません。' });
      }
      const ip = clientIp(req);
      const now = Date.now();
      let attempt = adminLoginAttempts.get(ip);
      if (!attempt || attempt.resetAt <= now) {
        attempt = { count: 0, resetAt: now + ADMIN_LOGIN_WINDOW };
        adminLoginAttempts.set(ip, attempt);
      }
      if (attempt.count >= 5) {
        return json(res, 429, { error: 'ログイン試行回数が多すぎます。15分後にもう一度試してください。' });
      }
      const body = await readBody(req);
      if (!secretsEqual(body.password, configuredPassword)) {
        attempt.count++;
        return json(res, 401, { error: '管理者パスワードが違います。' });
      }
      adminLoginAttempts.delete(ip);
      const token = crypto.randomBytes(32).toString('hex');
      adminSessions.set(token, { createdAt: now, expiresAt: now + ADMIN_SESSION_TTL });
      return json(res, 200, { token, expiresIn: ADMIN_SESSION_TTL });
    }

    if (route.startsWith('/api/admin/')) {
      const admin = getAdminSession(req);
      if (!admin) return json(res, 401, { error: '管理者認証の有効期限が切れました。もう一度ログインしてください。' });
      if (method === 'POST' && route === '/api/admin/logout') {
        const header = String(req.headers.authorization || '');
        const token = header.startsWith('Bearer ') ? header.slice(7) : '';
        adminSessions.delete(token);
        return json(res, 200, { ok: true });
      }
      if (method === 'GET' && route === '/api/admin/users') {
        const term = String(url.searchParams.get('q') || '').trim().slice(0, 64).replace(/[%,()_*]/g, '');
        const offset = Math.max(0, Math.min(1000000, parseInt(url.searchParams.get('offset') || '0', 10) || 0));
        const params = { select: 'id,name,created_at', order: 'created_at.desc', limit: '100', offset: String(offset) };
        if (term) params.or = '(id.ilike.*' + term + '*,name.ilike.*' + term + '*)';
        const rows = await dbRequest('sr_players', { query: q(params) });
        const users = rows.map(player => ({
          id: player.id,
          name: player.name,
          createdAt: player.created_at,
          online: isOnline(player.id)
        }));
        return json(res, 200, { users, offset, hasMore: rows.length === 100 });
      }
      return json(res, 404, { error: '管理者APIが見つかりません。' });
    }

    const user = await authUser(req);
    if (!user) return json(res, 401, { error: 'プレイヤー認証が必要です。ページを再読み込みしてください。' });

    if (method === 'POST' && route === '/api/heartbeat') {
      onlineUsers.set(user.id, { expiresAt: Date.now() + ONLINE_TTL });
      return json(res, 200, { ok: true });
    }
    if (method === 'GET' && route === '/api/me') {
      return json(res, 200, { user: publicUser(user) });
    }
    if (method === 'GET' && route === '/api/friends') {
      await removeExpiredInvites();
      const [forward, backward, incomingRows, outgoingRows] = await Promise.all([
        dbRequest('sr_friendships', { query: q({ select: 'friend_id', user_id: 'eq.' + user.id }) }),
        dbRequest('sr_friendships', { query: q({ select: 'user_id', friend_id: 'eq.' + user.id }) }),
        dbRequest('sr_friend_requests', { query: q({ select: 'id,from_id', to_id: 'eq.' + user.id }) }),
        dbRequest('sr_friend_requests', { query: q({ select: 'id,to_id', from_id: 'eq.' + user.id }) })
      ]);
      const ids = [...forward.map(x => x.friend_id), ...backward.map(x => x.user_id),
        ...incomingRows.map(x => x.from_id), ...outgoingRows.map(x => x.to_id)];
      const players = await getPlayers(ids);
      const byId = Object.fromEntries(players.map(p => [p.id, p]));
      const friendIds = [...new Set([...forward.map(x => x.friend_id), ...backward.map(x => x.user_id)])];
      const friends = friendIds.map(id => publicUser(byId[id])).filter(Boolean);
      const incoming = incomingRows.map(x => ({ id: x.id, from: x.from_id, fromName: byId[x.from_id]?.name || 'Player' }));
      const outgoing = outgoingRows.map(x => ({ id: x.id, to: x.to_id, toName: byId[x.to_id]?.name || 'Player' }));
      return json(res, 200, { friends, incoming, outgoing });
    }
    if (method === 'GET' && route === '/api/search') {
      const term = String(url.searchParams.get('q') || '').trim();
      if (term.length < 2) return json(res, 200, { results: [] });
      const [players, a, b] = await Promise.all([
        dbRequest('sr_players', { query: q({ select: 'id,name', or: '(id.ilike.*' + term.replace(/[%,()]/g, '') + '*,name.ilike.*' + term.replace(/[%,()]/g, '') + '*)', limit: '30' }) }),
        dbRequest('sr_friendships', { query: q({ select: 'friend_id', user_id: 'eq.' + user.id }) }),
        dbRequest('sr_friendships', { query: q({ select: 'user_id', friend_id: 'eq.' + user.id }) })
      ]);
      const friends = new Set([...a.map(x => x.friend_id), ...b.map(x => x.user_id)]);
      const results = players.filter(p => p.id !== user.id && !friends.has(p.id)).slice(0, 12).map(publicUser);
      return json(res, 200, { results });
    }
    if (method === 'POST' && route === '/api/friends/request') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      if (targetId === user.id) return json(res, 404, { error: 'プレイヤーが見つかりません。' });
      const target = await dbRequest('sr_players', { query: q({ select: 'id', id: 'eq.' + targetId, limit: '1' }) });
      if (!target.length) return json(res, 404, { error: 'プレイヤーが見つかりません。' });
      const [a, b, reverse, existing] = await Promise.all([
        dbRequest('sr_friendships', { query: q({ select: 'friend_id', user_id: 'eq.' + user.id, friend_id: 'eq.' + targetId }) }),
        dbRequest('sr_friendships', { query: q({ select: 'user_id', user_id: 'eq.' + targetId, friend_id: 'eq.' + user.id }) }),
        dbRequest('sr_friend_requests', { query: q({ select: 'id', from_id: 'eq.' + targetId, to_id: 'eq.' + user.id, limit: '1' }) }),
        dbRequest('sr_friend_requests', { query: q({ select: 'id', from_id: 'eq.' + user.id, to_id: 'eq.' + targetId, limit: '1' }) })
      ]);
      if (a.length || b.length) return json(res, 409, { error: '既にフレンドです。' });
      if (reverse.length) {
        await dbRequest('sr_friendships', { method: 'POST', body: [
          { user_id: user.id, friend_id: targetId }, { user_id: targetId, friend_id: user.id }
        ], prefer: 'resolution=ignore-duplicates,return=minimal' });
        await dbRequest('sr_friend_requests', { method: 'DELETE', query: q({ id: 'eq.' + reverse[0].id }), prefer: 'return=minimal' });
        return json(res, 200, { ok: true, accepted: true });
      }
      if (existing.length) return json(res, 409, { error: '申請済みです。' });
      await dbRequest('sr_friend_requests', { method: 'POST', body: { from_id: user.id, to_id: targetId } });
      return json(res, 201, { ok: true });
    }
    if (method === 'POST' && route === '/api/friends/respond') {
      const body = await readBody(req);
      const rows = await dbRequest('sr_friend_requests', { query: q({ select: 'id,from_id', id: 'eq.' + String(body.requestId || ''), to_id: 'eq.' + user.id, limit: '1' }) });
      if (!rows.length) return json(res, 404, { error: '申請が見つかりません。' });
      if (body.accept) {
        await dbRequest('sr_friendships', { method: 'POST', body: [
          { user_id: user.id, friend_id: rows[0].from_id }, { user_id: rows[0].from_id, friend_id: user.id }
        ], prefer: 'resolution=ignore-duplicates,return=minimal' });
      }
      await dbRequest('sr_friend_requests', { method: 'DELETE', query: q({ id: 'eq.' + rows[0].id }), prefer: 'return=minimal' });
      return json(res, 200, { ok: true });
    }
    if (method === 'POST' && route === '/api/friends/remove') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      await dbRequest('sr_friendships', { method: 'DELETE', query: q({ or: '(and(user_id.eq.' + user.id + ',friend_id.eq.' + targetId + '),and(user_id.eq.' + targetId + ',friend_id.eq.' + user.id + '))' }), prefer: 'return=minimal' });
      return json(res, 200, { ok: true });
    }
    if (method === 'POST' && route === '/api/invites') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').toUpperCase();
      const code = String(body.code || '').toLowerCase().replace(/[^a-z0-9]/g, '');
      const friendship = await dbRequest('sr_friendships', { query: q({ select: 'friend_id', user_id: 'eq.' + user.id, friend_id: 'eq.' + targetId, limit: '1' }) });
      if (!friendship.length) return json(res, 403, { error: 'フレンドにのみ招待できます。' });
      if (!/^[a-z0-9]{4,16}$/.test(code)) return json(res, 400, { error: 'パーティコードが正しくありません。' });
      await dbRequest('sr_party_invites', { method: 'DELETE', query: q({ from_id: 'eq.' + user.id, to_id: 'eq.' + targetId }), prefer: 'return=minimal' });
      await dbRequest('sr_party_invites', { method: 'POST', body: {
        from_id: user.id, to_id: targetId, party_code: code,
        expires_at: new Date(Date.now() + INVITE_TTL).toISOString()
      } });
      return json(res, 201, { ok: true });
    }
    if (method === 'GET' && route === '/api/invites') {
      await removeExpiredInvites();
      const rows = await dbRequest('sr_party_invites', { query: q({ select: 'id,from_id,party_code,created_at', to_id: 'eq.' + user.id, order: 'created_at.desc' }) });
      const players = await getPlayers(rows.map(x => x.from_id));
      const byId = Object.fromEntries(players.map(p => [p.id, p]));
      const invites = rows.map(x => ({ id: x.id, from: x.from_id, fromName: byId[x.from_id]?.name || 'Player', code: x.party_code, createdAt: Date.parse(x.created_at) }));
      return json(res, 200, { invites });
    }
    if (method === 'POST' && route === '/api/invites/respond') {
      const body = await readBody(req);
      const rows = await dbRequest('sr_party_invites', { query: q({ select: 'id,party_code', id: 'eq.' + String(body.inviteId || ''), to_id: 'eq.' + user.id, expires_at: 'gt.' + new Date().toISOString(), limit: '1' }) });
      if (!rows.length) return json(res, 404, { error: '招待の有効期限が切れています。' });
      await dbRequest('sr_party_invites', { method: 'DELETE', query: q({ id: 'eq.' + rows[0].id }), prefer: 'return=minimal' });
      return json(res, 200, { ok: true, code: body.accept ? rows[0].party_code : null });
    }
    return json(res, 404, { error: 'APIが見つかりません。' });
  } catch (err) {
    console.error('API error:', err.message);
    return json(res, err.status && err.status >= 400 && err.status < 500 ? 400 : 500, {
      error: err.message === 'Supabase環境変数が設定されていません'
        ? 'サーバーのデータベース設定が不足しています。Renderの環境変数を確認してください。'
        : 'サーバーでエラーが発生しました。'
    });
  }
}

const srv = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  if (url.pathname === '/healthz') { res.end('ok'); return; }
  if (url.pathname.startsWith('/api/')) { handleApi(req, res, url); return; }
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
