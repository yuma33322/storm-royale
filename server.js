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
const chatRateLimits = new Map();
const adminChatRateLimits = new Map();
const ADMIN_DM_MARKER = '\u2063';
let warnedBanTableMissing = false;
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
    err.dbCode = data && data.code ? data.code : '';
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
function isMatchPresence(presence) {
  if (!presence) return false;
  if (presence.stage === 'match') return true;
  if (presence.stage === 'lobby') return false;
  const matchMode = presence.mode === 'ffa' || presence.mode === 'standard';
  if (!matchMode) return false;
  // Older clients may not yet include the explicit stage field.
  if (presence.ready === 1) return true;
  return Number.isFinite(presence.x) && Number.isFinite(presence.y) && Number.isFinite(presence.z);
}
function cleanUsername(raw) {
  return String(raw == null ? '' : raw).normalize('NFKC').trim().replace(/\s+/g, ' ');
}
function validUsername(name) {
  const length = Array.from(name).length;
  return length >= 4 && length <= 16 && /^[\p{L}\p{N} -]+$/u.test(name);
}
async function usernameTaken(name, exceptId) {
  const params = { select: 'id', name: 'ilike.' + name, limit: '1' };
  if (exceptId) params.id = 'neq.' + exceptId;
  const rows = await dbRequest('sr_players', { query: q(params) });
  return !!(rows && rows.length);
}
async function getBanRecord(playerId) {
  try {
    const rows = await dbRequest('sr_bans', {
      query: q({ select: 'player_id,reason,banned_by,created_at', player_id: 'eq.' + playerId, limit: '1' })
    });
    return rows && rows[0] ? rows[0] : null;
  } catch (err) {
    // Keep existing game accounts working until the one-time sr_bans SQL migration is run.
    if (err.dbCode === 'PGRST205' || err.status === 404) {
      if (!warnedBanTableMissing) {
        warnedBanTableMissing = true;
        console.warn('sr_bans table is not ready; account ban checks are temporarily unavailable.');
      }
      return null;
    }
    throw err;
  }
}
async function getBanRecords(playerIds) {
  const ids = [...new Set(playerIds)].filter(Boolean);
  if (!ids.length) return [];
  try {
    return await dbRequest('sr_bans', {
      query: q({ select: 'player_id,reason,banned_by,created_at', player_id: 'in.(' + ids.join(',') + ')' })
    });
  } catch (err) {
    if (err.dbCode === 'PGRST205' || err.status === 404) return [];
    throw err;
  }
}
async function isFriendPair(userId, friendId) {
  if (!userId || !friendId || userId === friendId) return false;
  const [forward, backward] = await Promise.all([
    dbRequest('sr_friendships', {
      query: q({ select: 'friend_id', user_id: 'eq.' + userId, friend_id: 'eq.' + friendId, limit: '1' })
    }),
    dbRequest('sr_friendships', {
      query: q({ select: 'user_id', user_id: 'eq.' + friendId, friend_id: 'eq.' + userId, limit: '1' })
    })
  ]);
  return !!((forward && forward.length) || (backward && backward.length));
}
async function hasAdminDmPair(userId, otherId) {
  if (!userId || !otherId || userId === otherId) return false;
  const rows = await dbRequest('sr_friend_messages', {
    query: q({
      select: 'message',
      or: '(and(from_id.eq.' + userId + ',to_id.eq.' + otherId + '),and(from_id.eq.' + otherId + ',to_id.eq.' + userId + '))',
      message: 'like.' + ADMIN_DM_MARKER + '*',
      order: 'created_at.desc',
      limit: '1'
    })
  });
  return !!(rows && rows.length);
}
async function canChatPair(userId, otherId) {
  if (await isFriendPair(userId, otherId)) return true;
  return hasAdminDmPair(userId, otherId);
}
async function authUserByToken(token) {
  if (!token) return null;
  const hash = crypto.createHash('sha256').update(token).digest('hex');
  const rows = await dbRequest('sr_players', {
    query: q({ select: 'id,name,token_hash', token_hash: 'eq.' + hash, limit: '1' })
  });
  if (!rows || !rows[0]) return null;
  const ban = await getBanRecord(rows[0].id);
  return { ...rows[0], isBanned: !!ban, banReason: ban ? ban.reason : '' };
}
async function authUser(req) {
  const header = String(req.headers.authorization || '');
  const token = header.startsWith('Bearer ') ? header.slice(7) : '';
  return authUserByToken(token);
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
      const name = cleanUsername(body.name);
      if (!validUsername(name)) return json(res, 400, { error: 'ユーザー名は4〜16文字で入力してください。使用できるのは文字・数字・スペース・ハイフンです。' });
      if (await usernameTaken(name)) return json(res, 409, { error: 'そのユーザー名は既に使われています。別の名前にしてください。' });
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
      const playerHeader = String(req.headers.authorization || '');
      const playerToken = playerHeader.startsWith('Bearer ') ? playerHeader.slice(7) : '';
      const adminPlayer = await authUserByToken(playerToken);
      if (!adminPlayer) {
        return json(res, 401, { error: 'ゲームにログインした状態で管理者認証を行ってください。' });
      }
      if (adminPlayer.isBanned) {
        return json(res, 403, { error: '利用停止中のアカウントでは管理者パネルを開けません。' });
      }
      adminLoginAttempts.delete(ip);
      const token = crypto.randomBytes(32).toString('hex');
      adminSessions.set(token, {
        createdAt: now,
        expiresAt: now + ADMIN_SESSION_TTL,
        playerId: adminPlayer.id
      });
      return json(res, 200, { token, expiresIn: ADMIN_SESSION_TTL, playerId: adminPlayer.id });
    }

    if (route.startsWith('/api/admin/')) {
      const admin = getAdminSession(req);
      if (!admin) return json(res, 401, { error: '管理者認証の有効期限が切れました。もう一度ログインしてください。' });
      if (method === 'POST' && route === '/api/admin/chat') {
        const body = await readBody(req);
        const targetId = String(body.targetId || '').trim().toUpperCase();
        const message = String(body.message || '').trim();
        if (!/^SR-[A-F0-9]{6}$/.test(targetId)) return json(res, 400, { error: '送り先のプレイヤーIDが正しくありません。' });
        if (targetId === admin.playerId) return json(res, 400, { error: '自分自身にはDMを送信できません。' });
        if (!message || message.length > 500 || message.includes(ADMIN_DM_MARKER)) return json(res, 400, { error: 'メッセージは1〜500文字で入力してください。' });
        const targets = await getPlayers([targetId]);
        if (!targets.length) return json(res, 404, { error: '送り先のプレイヤーが見つかりません。' });
        const now = Date.now();
        const recent = (adminChatRateLimits.get(admin.playerId) || []).filter(time => now - time < 5000);
        if (recent.length >= 20) return json(res, 429, { error: '送信が速すぎます。少し待ってください。' });
        recent.push(now);
        adminChatRateLimits.set(admin.playerId, recent);
        let saved;
        try {
          const rows = await dbRequest('sr_friend_messages', {
            method: 'POST',
            body: { from_id: admin.playerId, to_id: targetId, message: ADMIN_DM_MARKER + message }
          });
          saved = rows && rows[0] ? rows[0] : null;
        } catch (err) {
          if (err.dbCode === 'PGRST205') {
            return json(res, 503, { code: 'CHAT_TABLE_MISSING', error: 'チャット用テーブル sr_friend_messages がまだ作成されていません。Supabase SQL Editorでチャット用SQLを実行してください。' });
          }
          throw err;
        }
        return json(res, 201, {
          ok: true,
          target: { id: targets[0].id, name: targets[0].name },
          message: saved ? { id: saved.id, createdAt: saved.created_at } : null
        });
      }
      if (method === 'POST' && route === '/api/admin/logout') {
        const header = String(req.headers.authorization || '');
        const token = header.startsWith('Bearer ') ? header.slice(7) : '';
        adminSessions.delete(token);
        return json(res, 200, { ok: true });
      }
      if (method === 'GET' && route === '/api/admin/live') {
        const liveRooms = [];
        for (const [roomName, room] of rooms) {
          const players = [...room.entries()].map(([peer, client]) => {
            const pres = client.pres || {};
            const inMatch = isMatchPresence(pres);
            return {
              peer,
              playerId: client.playerId || '',
              name: String(pres.nm || 'Player').slice(0, 24),
              host: !!pres.hs,
              x: Number.isFinite(pres.x) ? pres.x : null,
              y: Number.isFinite(pres.y) ? pres.y : null,
              z: Number.isFinite(pres.z) ? pres.z : null,
              hp: Number.isFinite(pres.hp) ? Math.max(0, Math.min(100, pres.hp)) : null,
              shield: Number.isFinite(pres.shield) ? Math.max(0, Math.min(100, pres.shield)) : null,
              alive: pres.al === 1 || pres.al === 2,
              down: pres.al === 2,
              mode: pres.mode === 'ffa' ? 'ffa' : (pres.mode === 'standard' ? 'standard' : ''),
              stage: inMatch ? 'match' : 'lobby',
              inMatch
            };
          });
          const stage = players.some(player => player.inMatch) ? 'match' : 'lobby';
          liveRooms.push({
            code: roomName.replace(/^party-/, '').toUpperCase(),
            stage,
            mode: players.some(player => player.mode === 'ffa') ? 'ffa' : 'standard',
            players
          });
        }
        liveRooms.sort((a, b) => (a.stage === b.stage ? a.code.localeCompare(b.code) : (a.stage === 'match' ? -1 : 1)));
        return json(res, 200, { rooms: liveRooms, updatedAt: Date.now() });
      }
      if (method === 'GET' && route === '/api/admin/users') {
        const term = String(url.searchParams.get('q') || '').trim().slice(0, 64).replace(/[%,()_*]/g, '');
        const offset = Math.max(0, Math.min(1000000, parseInt(url.searchParams.get('offset') || '0', 10) || 0));
        const params = { select: 'id,name,created_at', order: 'created_at.desc', limit: '100', offset: String(offset) };
        if (term) params.or = '(id.ilike.*' + term + '*,name.ilike.*' + term + '*)';
        const rows = await dbRequest('sr_players', { query: q(params) });
        const bans = await getBanRecords(rows.map(player => player.id));
        const banById = Object.fromEntries(bans.map(ban => [ban.player_id, ban]));
        const liveByPlayer = new Map();
        for (const [roomName, room] of rooms) {
          const members = [...room.values()];
          const stage = members.some(client => isMatchPresence(client.pres)) ? 'match' : 'lobby';
          for (const client of members) if (client.playerId) liveByPlayer.set(client.playerId, { stage, roomCode: roomName.replace(/^party-/, '').toUpperCase() });
        }
        const users = rows.map(player => {
          const ban = banById[player.id];
          const online = isOnline(player.id);
          return {
            id: player.id,
            name: player.name,
            createdAt: player.created_at,
            online,
            // Any online player outside a match is considered to be in the game lobby,
            // even when they are not currently inside a party room.
            liveStatus: liveByPlayer.get(player.id)?.stage || (online ? 'lobby' : ''),
            roomCode: liveByPlayer.get(player.id)?.roomCode || '',
            banned: !!ban,
            banReason: ban ? ban.reason : ''
          };
        });
        return json(res, 200, { users, offset, hasMore: rows.length === 100 });
      }
      if (method === 'POST' && route === '/api/admin/ban') {
        const body = await readBody(req);
        const playerId = String(body.playerId || '').trim().toUpperCase();
        const reason = String(body.reason || '').trim().replace(/[<>]/g, '').slice(0, 300);
        if (!/^SR-[A-F0-9]{6}$/.test(playerId)) return json(res, 400, { error: 'プレイヤーIDが正しくありません。' });
        if (admin.playerId && playerId === admin.playerId) {
          return json(res, 403, { error: '管理者自身のアカウントはBANできません。' });
        }
        const target = await dbRequest('sr_players', { query: q({ select: 'id', id: 'eq.' + playerId, limit: '1' }) });
        if (!target.length) return json(res, 404, { error: 'プレイヤーが見つかりません。' });
        await dbRequest('sr_bans', {
          method: 'POST',
          query: q({ on_conflict: 'player_id' }),
          body: { player_id: playerId, reason, banned_by: 'ADMIN' },
          prefer: 'resolution=merge-duplicates,return=representation'
        });
        onlineUsers.delete(playerId);
        if (wss) {
          for (const client of wss.clients) {
            if (client.playerId === playerId) client.close(4403, 'Account banned');
          }
        }
        return json(res, 200, { ok: true, playerId, banned: true });
      }
      if (method === 'POST' && route === '/api/admin/delete') {
        const body = await readBody(req);
        const playerId = String(body.playerId || '').trim().toUpperCase();
        if (!/^SR-[A-F0-9]{6}$/.test(playerId)) {
          return json(res, 400, { error: 'プレイヤーIDが正しくありません。' });
        }
        if (admin.playerId && playerId === admin.playerId) {
          return json(res, 403, { error: '管理者自身のアカウントは削除できません。' });
        }
        const target = await dbRequest('sr_players', {
          query: q({ select: 'id,name', id: 'eq.' + playerId, limit: '1' })
        });
        if (!target.length) return json(res, 404, { error: 'プレイヤーが見つかりません。' });

        const deleteRows = async (table, filters, optional) => {
          try {
            await dbRequest(table, {
              method: 'DELETE',
              query: q(filters),
              prefer: 'return=minimal'
            });
          } catch (err) {
            if (optional && (err.dbCode === 'PGRST205' || err.status === 404)) return;
            throw err;
          }
        };

        // Remove every relationship and stored item linked to this player before deleting the account.
        await deleteRows('sr_friend_messages', {
          or: '(from_id.eq.' + playerId + ',to_id.eq.' + playerId + ')'
        }, true);
        await deleteRows('sr_friend_requests', {
          or: '(from_id.eq.' + playerId + ',to_id.eq.' + playerId + ')'
        }, false);
        await deleteRows('sr_party_invites', {
          or: '(from_id.eq.' + playerId + ',to_id.eq.' + playerId + ')'
        }, false);
        await deleteRows('sr_friendships', {
          or: '(user_id.eq.' + playerId + ',friend_id.eq.' + playerId + ')'
        }, false);
        await deleteRows('sr_bans', { player_id: 'eq.' + playerId }, true);

        const removed = await dbRequest('sr_players', {
          method: 'DELETE',
          query: q({ id: 'eq.' + playerId }),
          prefer: 'return=representation'
        });
        if (!removed || !removed.length) {
          return json(res, 404, { error: 'アカウントが見つからないか、すでに削除されています。' });
        }

        onlineUsers.delete(playerId);
        for (const [token, session] of adminSessions) {
          if (session.playerId === playerId) adminSessions.delete(token);
        }
        if (wss) {
          for (const client of wss.clients) {
            if (client.playerId === playerId) client.close(4404, 'Account deleted');
          }
        }
        return json(res, 200, {
          ok: true,
          playerId,
          deleted: true,
          message: 'アカウントと関連データを削除しました。新しいユーザー名で最初から登録できます。'
        });
      }
      if (method === 'POST' && route === '/api/admin/unban') {
        const body = await readBody(req);
        const playerId = String(body.playerId || '').trim().toUpperCase();
        if (!/^SR-[A-F0-9]{6}$/.test(playerId)) return json(res, 400, { error: 'プレイヤーIDが正しくありません。' });
        await dbRequest('sr_bans', {
          method: 'DELETE',
          query: q({ player_id: 'eq.' + playerId }),
          prefer: 'return=minimal'
        });
        return json(res, 200, { ok: true, playerId, banned: false });
      }
      return json(res, 404, { error: '管理者APIが見つかりません。' });
    }

    const user = await authUser(req);
    if (!user) return json(res, 401, { error: 'プレイヤー認証が必要です。ページを再読み込みしてください。' });
    if (user.isBanned) return json(res, 403, {
      code: 'ACCOUNT_BANNED',
      error: user.banReason ? 'このアカウントは利用停止されています。理由：' + user.banReason : 'このアカウントは利用停止されています。'
    });

    if (method === 'POST' && route === '/api/name') {
      const body = await readBody(req);
      const name = cleanUsername(body.name);
      if (!validUsername(name)) return json(res, 400, { error: 'ユーザー名は4〜16文字で入力してください。使用できるのは文字・数字・スペース・ハイフンです。' });
      if (await usernameTaken(name, user.id)) return json(res, 409, { error: 'そのユーザー名は既に使われています。別の名前にしてください。' });
      const rows = await dbRequest('sr_players', {
        method: 'PATCH', query: q({ id: 'eq.' + user.id }), body: { name }, prefer: 'return=representation'
      });
      const updated = rows && rows[0] ? rows[0] : { id: user.id, name };
      return json(res, 200, { user: { id: updated.id, name: updated.name, online: isOnline(user.id) } });
    }
    if (method === 'POST' && route === '/api/heartbeat') {
      onlineUsers.set(user.id, { expiresAt: Date.now() + ONLINE_TTL });
      return json(res, 200, { ok: true });
    }
    if (method === 'GET' && route === '/api/me') {
      return json(res, 200, { user: publicUser(user) });
    }
    if (method === 'GET' && route === '/api/progression') {
      let rows = await dbRequest('sr_player_progress', {
        query: q({ select: 'player_id,xp,level,coins,total_kills,matches_played,wins,current_streak,best_streak,updated_at', player_id: 'eq.' + user.id, limit: '1' })
      });
      if (!rows || !rows[0]) {
        await dbRequest('sr_player_progress', {
          method: 'POST',
          body: { player_id: user.id },
          prefer: 'resolution=ignore-duplicates,return=representation'
        });
        rows = await dbRequest('sr_player_progress', {
          query: q({ select: 'player_id,xp,level,coins,total_kills,matches_played,wins,current_streak,best_streak,updated_at', player_id: 'eq.' + user.id, limit: '1' })
        });
      }
      if (!rows || !rows[0]) throw new Error('プレイヤー成長データを取得できませんでした');
      return json(res, 200, { profile: rows[0] });
    }
    if (method === 'POST' && route === '/api/progression/finish') {
      const body = await readBody(req);
      const matchId = String(body.matchId || '');
      const kills = Number(body.kills);
      const placement = Number(body.placement);
      const won = body.won === true;
      if (!/^[A-Za-z0-9_-]{8,80}$/.test(matchId)) return json(res, 400, { error: '試合IDが正しくありません。' });
      if (!Number.isInteger(kills) || kills < 0 || kills > 47) return json(res, 400, { error: 'キル数が正しくありません。' });
      if (!Number.isInteger(placement) || placement < 1 || placement > 48) return json(res, 400, { error: '順位が正しくありません。' });
      if (won && placement !== 1) return json(res, 400, { error: '勝利時の順位が正しくありません。' });
      const result = await dbRequest('rpc/sr_apply_match_result', {
        method: 'POST',
        body: {
          p_player_id: user.id,
          p_match_id: matchId,
          p_kills: kills,
          p_placement: placement,
          p_won: won
        }
      });
      return json(res, 200, result);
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
    if (method === 'GET' && route === '/api/chat/notifications') {
      const requestedAfter = Date.parse(String(url.searchParams.get('after') || ''));
      const after = Number.isFinite(requestedAfter) ? new Date(requestedAfter).toISOString() : new Date(Date.now() - 5000).toISOString();
      let rows;
      try {
        rows = await dbRequest('sr_friend_messages', {
          query: q({
            select: 'id,from_id,to_id,message,created_at',
            to_id: 'eq.' + user.id,
            created_at: 'gt.' + after,
            order: 'created_at.asc',
            limit: '50'
          })
        });
      } catch (err) {
        if (err.dbCode === 'PGRST205') return json(res, 503, { code: 'CHAT_TABLE_MISSING', error: 'チャット用テーブル sr_friend_messages がまだ作成されていません。' });
        throw err;
      }
      const people = await getPlayers((rows || []).map(row => row.from_id));
      const names = Object.fromEntries(people.map(person => [person.id, person.name]));
      return json(res, 200, {
        notifications: (rows || []).map(row => {
          const fromAdmin = typeof row.message === 'string' && row.message.startsWith(ADMIN_DM_MARKER);
          return {
            id: row.id,
            fromId: row.from_id,
            fromName: fromAdmin ? '管理者' : (names[row.from_id] || 'Player'),
            fromAdmin,
            message: fromAdmin ? row.message.slice(ADMIN_DM_MARKER.length) : row.message,
            createdAt: row.created_at
          };
        }),
        checkedAt: new Date().toISOString()
      });
    }
    if (method === 'GET' && route === '/api/chat') {
      const targetId = String(url.searchParams.get('with') || '').trim().toUpperCase();
      if (!/^SR-[A-F0-9]{6}$/.test(targetId)) return json(res, 400, { error: '相手のプレイヤーIDが正しくありません。' });
      let messages, people;
      try {
        [messages, people] = await Promise.all([
          dbRequest('sr_friend_messages', {
            query: q({
              select: 'id,from_id,to_id,message,created_at',
              or: '(and(from_id.eq.' + user.id + ',to_id.eq.' + targetId + '),and(from_id.eq.' + targetId + ',to_id.eq.' + user.id + '))',
              order: 'created_at.desc',
              limit: '100'
            })
          }),
          getPlayers([targetId])
        ]);
      } catch (err) {
        if (err.dbCode === 'PGRST205') {
          return json(res, 503, {
            code: 'CHAT_TABLE_MISSING',
            error: 'チャット用テーブル sr_friend_messages がまだ作成されていません。Supabase SQL Editorでチャット用SQLを実行してください。'
          });
        }
        throw err;
      }
      const allowed = await isFriendPair(user.id, targetId) || await hasAdminDmPair(user.id, targetId);
      if (!allowed) return json(res, 403, { error: 'フレンド、または管理者からDMが届いた相手とのみチャットできます。' });
      return json(res, 200, {
        peer: people[0] ? { id: people[0].id, name: people[0].name } : { id: targetId, name: 'Player' },
        messages: messages.reverse().map(row => {
          const fromAdmin = typeof row.message === 'string' && row.message.startsWith(ADMIN_DM_MARKER);
          return {
            id: row.id, fromId: row.from_id, toId: row.to_id,
            message: fromAdmin ? row.message.slice(ADMIN_DM_MARKER.length) : row.message,
            fromAdmin, createdAt: row.created_at,
            mine: row.from_id === user.id
          };
        })
      });
    }
    if (method === 'POST' && route === '/api/chat') {
      const body = await readBody(req);
      const targetId = String(body.targetId || '').trim().toUpperCase();
      const message = String(body.message || '').trim();
      if (!/^SR-[A-F0-9]{6}$/.test(targetId)) return json(res, 400, { error: '相手のプレイヤーIDが正しくありません。' });
      if (!message || message.length > 500 || message.includes(ADMIN_DM_MARKER)) return json(res, 400, { error: 'メッセージは1〜500文字で入力してください。' });
      if (!await canChatPair(user.id, targetId)) return json(res, 403, { error: 'フレンド、または管理者からDMが届いた相手とのみチャットできます。' });
      if (await getBanRecord(targetId)) return json(res, 403, { error: 'このフレンドは現在利用停止中です。' });
      const now = Date.now();
      const recent = (chatRateLimits.get(user.id) || []).filter(time => now - time < 5000);
      if (recent.length >= 8) return json(res, 429, { error: '送信が速すぎます。少し待ってください。' });
      recent.push(now);
      chatRateLimits.set(user.id, recent);
      let rows;
      try {
        rows = await dbRequest('sr_friend_messages', {
          method: 'POST',
          body: { from_id: user.id, to_id: targetId, message }
        });
      } catch (err) {
        if (err.dbCode === 'PGRST205') {
          return json(res, 503, {
            code: 'CHAT_TABLE_MISSING',
            error: 'チャット用テーブル sr_friend_messages がまだ作成されていません。Supabase SQL Editorでチャット用SQLを実行してください。'
          });
        }
        throw err;
      }
      const saved = rows && rows[0] ? rows[0] : null;
      return json(res, 201, {
        ok: true,
        message: saved ? {
          id: saved.id, fromId: saved.from_id, toId: saved.to_id,
          message: saved.message, createdAt: saved.created_at, mine: true
        } : null
      });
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
    if (err.dbCode === '23505') {
      return json(res, 409, { error: 'そのユーザー名は既に使われています。別の名前にしてください。' });
    }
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
  res.writeHead(200, {
    'Content-Type': 'text/html; charset=utf-8',
    'Cache-Control': 'no-store, no-cache, must-revalidate, proxy-revalidate, max-age=0',
    'Pragma': 'no-cache',
    'Expires': '0'
  });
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

wss.on('connection', async (ws, req) => {
  let account;
  try {
    const wsUrl = new URL(req.url, 'http://localhost');
    account = await authUserByToken(wsUrl.searchParams.get('token') || '');
  } catch (err) {
    console.error('WebSocket account check failed:', err.message);
    ws.close(1011, 'Account check failed');
    return;
  }
  if (!account) { ws.close(4401, 'Authentication required'); return; }
  if (account.isBanned) { ws.close(4403, 'Account banned'); return; }
  ws.playerId = account.id;
  const id = 'p' + (nextId++);
  let room = null;
  ws.send(JSON.stringify({ t: 'hello', id }));

  function leave() {
    if (!room) return;
    const current = rooms.get(room);
    if (current) {
      current.delete(id);
      if (current.size === 0) rooms.delete(room);
      else {
        if (current.hostId === id) {
          current.hostId = current.keys().next().value;
          const promoted = current.get(current.hostId);
          if (promoted) promoted.pres.hs = 1;
        }
        broadcast(room);
      }
    }
    room = null;
  }

  ws.on('message', message => {
    let data;
    try { data = JSON.parse(message); } catch (_) { return; }
    if (data.t === 'join' && typeof data.name === 'string' && /^[a-z0-9][a-z0-9_.-]{0,47}$/.test(data.name)) {
      leave();
      let current = rooms.get(data.name);
      if (!current) { current = new Map(); current.hostId = id; rooms.set(data.name, current); }
      if (current.size >= 8) return;
      room = data.name;
      current.set(id, { ws, playerId: ws.playerId, pres: { hs: current.hostId === id ? 1 : 0 }, lastBotHit: 0, playerHitTimes: [] });
      broadcast(room);
    } else if (data.t === 'pres' && room && data.patch && typeof data.patch === 'object' && !Array.isArray(data.patch)) {
      const current = rooms.get(room);
      const client = current && current.get(id);
      if (!client) return;
      for (const key of Object.keys(data.patch)) {
        if (key === 'hs') continue;
        if (data.patch[key] === null) delete client.pres[key];
        else client.pres[key] = data.patch[key];
      }
      client.pres.hs = current.hostId === id ? 1 : 0;
      broadcast(room);
    } else if (data.t === 'game' && room && data.payload && typeof data.payload === 'object' && !Array.isArray(data.payload)) {
      const current = rooms.get(room);
      const sender = current && current.get(id);
      if (!sender) return;
      const type = String(data.payload.type || '');
      const hostOnly = ['bots', 'drop', 'matchEnd', 'playerDamage', 'playerHitConfirm', 'ffaPlacement', 'kill', 'buildPlaced', 'buildRemoved', 'buildDenied'];
      const peerRequests = ['buildRequest', 'buildRemoveRequest', 'playerHit'];
      if (hostOnly.includes(type) && !sender.pres.hs) return;
      if (type === 'botHit') {
        if (sender.pres.hs) return;
        const damage = Number(data.payload.damage);
        const botId = Number(data.payload.id);
        if (!Number.isInteger(botId) || !Number.isFinite(damage) || damage <= 0 || damage > 200) return;
        if (Date.now() - sender.lastBotHit < 35) return;
        sender.lastBotHit = Date.now();
      } else if (peerRequests.includes(type)) {
        if (sender.pres.hs) return;
        if (type === 'playerHit') {
          const targetPeer = String(data.payload.target || '');
          const damage = Number(data.payload.damage);
          const target = current.get(targetPeer);
          if (!/^[A-Za-z0-9_-]{1,48}$/.test(targetPeer) || targetPeer === id || !target) return;
          if (sender.pres.mode !== 'ffa' || sender.pres.ready !== 1 || sender.pres.al !== 1) return;
          if (target.pres.mode !== 'ffa' || target.pres.ready !== 1 || target.pres.al !== 1) return;
          if (!Number.isFinite(damage) || damage <= 0 || damage > 160) return;
          const now = Date.now();
          sender.playerHitTimes = (sender.playerHitTimes || []).filter(time => now - time < 100);
          if (sender.playerHitTimes.length >= 16) return;
          sender.playerHitTimes.push(now);
        } else if (type === 'buildRequest') {
          const piece = data.payload.piece;
          if (!piece || typeof piece !== 'object' || Array.isArray(piece)) return;
          if (typeof piece.id !== 'string' || piece.id.length > 80) return;
          if (!['wall', 'stair', 'floor', 'roof'].includes(piece.kind)) return;
          if (![piece.x, piece.y, piece.z, piece.rot].every(Number.isFinite)) return;
          if (Math.abs(piece.x) > 250 || Math.abs(piece.z) > 250 || piece.y < -5 || piece.y > 120) return;
          if (!Number.isInteger(piece.rot) || piece.rot < 0 || piece.rot > 3) return;
          const now = Date.now();
          if (now - (sender.lastBuildRequest || 0) < 65) return;
          sender.lastBuildRequest = now;
        } else {
          if (typeof data.payload.id !== 'string' || data.payload.id.length > 80) return;
          const now = Date.now();
          if (now - (sender.lastBuildRequest || 0) < 65) return;
          sender.lastBuildRequest = now;
        }
      } else if (!hostOnly.includes(type)) return;
      if (type === 'bots' && (!Array.isArray(data.payload.bots) || data.payload.bots.length > 60)) return;
      if (type === 'matchEnd' && typeof data.payload.win !== 'boolean') return;
      if (type === 'ffaPlacement' && (typeof data.payload.target !== 'string' || !Number.isInteger(data.payload.placement) || data.payload.placement < 1 || data.payload.placement > 8)) return;
      if (type === 'playerHitConfirm' && (typeof data.payload.attacker !== 'string' || typeof data.payload.target !== 'string' || !Number.isFinite(Number(data.payload.damage)) || Number(data.payload.damage) <= 0 || Number(data.payload.damage) > 160)) return;
      if (type === 'buildPlaced') {
        const piece = data.payload.piece;
        if (!piece || typeof piece !== 'object' || Array.isArray(piece)) return;
        if (typeof piece.id !== 'string' || piece.id.length > 80 || !['wall', 'stair', 'floor', 'roof'].includes(piece.kind)) return;
      }
      if (type === 'buildRemoved' && (typeof data.payload.id !== 'string' || data.payload.id.length > 80)) return;
      if (type === 'buildDenied' && (typeof data.payload.target !== 'string' || data.payload.target.length > 80)) return;
      const packet = JSON.stringify({ t: 'game', from: id, payload: data.payload });
      if (packet.length > 7800) return;
      if (type === 'playerHit') {
        const hostClient = current.get(current.hostId);
        if (hostClient && hostClient.ws.readyState === 1) hostClient.ws.send(packet);
        return;
      }
      for (const [peerId, client] of current) {
        if (peerId !== id && client.ws.readyState === 1) client.ws.send(packet);
      }
    }
  });

  ws.on('close', leave);
  ws.on('error', () => {});
});

srv.listen(PORT, () => console.log('listening on', PORT));
