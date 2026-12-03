try { require('dotenv').config(); } catch (e) { /* dotenv optional */ }
const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
const PORT = process.env.PORT || 3000;

// FIX: never serve server code, ban data or env files to the public
const BLOCKED = /^\/(server\.js|moderation\.json|package(-lock)?\.json|_env|\.env.*|node_modules)(\/|$)/i;
app.use((req, res, next) => {
  let p = req.path;
  try { p = decodeURIComponent(p); } catch (e) { return res.status(400).end(); }
  if (BLOCKED.test(p)) return res.status(404).end();
  next();
});
app.use(express.static(__dirname));

// FIX: ICE config comes from the server so a TURN server can be added via env vars
app.get('/ice', (req, res) => {
  const iceServers = [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }];
  if (process.env.TURN_URL) {
    iceServers.push({
      urls: process.env.TURN_URL.split(','),
      username: process.env.TURN_USER || '',
      credential: process.env.TURN_PASS || ''
    });
  }
  res.json(iceServers);
});

// ============================================================
//  Moderation: 3 strikes (from 3 DIFFERENT chats) = 3-day ban
// ============================================================
const STRIKE_LIMIT = 3;
const BAN_MS = 3 * 24 * 60 * 60 * 1000;
const MOD_FILE = path.join(__dirname, 'moderation.json');

let mod = { strikes: {}, bans: {} };
try {
  if (fs.existsSync(MOD_FILE)) mod = JSON.parse(fs.readFileSync(MOD_FILE, 'utf8'));
} catch (e) { console.warn('Could not read moderation.json:', e.message); }

function saveMod() {
  try { fs.writeFileSync(MOD_FILE, JSON.stringify(mod, null, 2)); }
  catch (e) { console.warn('Could not save moderation.json:', e.message); }
}

function getBan(uid) {
  const ban = mod.bans[uid];
  if (!ban) return null;
  if (Date.now() >= ban.until) {
    delete mod.bans[uid];
    delete mod.strikes[uid];
    saveMod();
    return null;
  }
  return ban;
}

// ---------- helpers ----------
const queues = { video: [], text: [] };

function dequeue(s) {
  for (const q of Object.values(queues)) {
    const i = q.indexOf(s);
    if (i > -1) q.splice(i, 1);
  }
}

function sameInterest(a, b) {
  return a && b && String(a).trim().toLowerCase() === String(b).trim().toLowerCase();
}

function clean(v, n) { return typeof v === 'string' ? v.trim().slice(0, n) : ''; }

function normPrefs(p) {
  p = p || {};
  return { country: clean(p.country, 8), gender: clean(p.gender, 8), interest: clean(p.interest, 40), uid: clean(p.uid, 80) };
}

// Break the link to the current partner (optionally telling them)
function unpair(s, notify) {
  const p = s.partner;
  s.partner = null;
  if (p && p.partner === s) {
    p.partner = null;
    if (notify) p.emit('partner-disconnected');
  }
}

// FIX: simple flood control (max 6 messages / 3 seconds)
function allowMsg(s) {
  const now = Date.now();
  s.msgTimes = (s.msgTimes || []).filter(t => now - t < 3000);
  if (s.msgTimes.length >= 6) return false;
  s.msgTimes.push(now);
  return true;
}

function broadcastOnlineCount() { io.emit('online-count', io.engine.clientsCount); }

function findMatch(socket, rawPrefs, kind) {
  const prefs = normPrefs(rawPrefs);
  socket.uid = prefs.uid || socket.id;

  const ban = getBan(socket.uid);
  if (ban) {
    socket.emit('banned', { until: ban.until, reason: ban.reason, count: ban.count });
    return;
  }

  // FIX: never sit in a queue twice, never keep an old partner
  dequeue(socket);
  unpair(socket, true);
  socket.prefs = prefs;

  const queue = queues[kind];
  const ok = s => s.id !== socket.id && s.connected;
  let partner = queue.find(s => ok(s) && sameInterest(s.prefs.interest, prefs.interest)) || queue.find(ok);

  if (!partner) { queue.push(socket); return; }

  dequeue(partner);
  socket.partner = partner;
  partner.partner = socket;

  if (kind === 'video') {
    const roomId = 'room-' + partner.id + '-' + socket.id;
    const partnerIsInitiator = partner.id < socket.id;
    partner.emit('matched', { roomId, partnerPrefs: socket.prefs, partnerUid: socket.uid, partnerId: socket.id, initiator: partnerIsInitiator });
    socket.emit('matched',  { roomId, partnerPrefs: partner.prefs, partnerUid: partner.uid, partnerId: partner.id, initiator: !partnerIsInitiator });
  } else {
    partner.emit('text-matched', socket.prefs);
    socket.emit('text-matched', partner.prefs);
  }
}

io.on('connection', (socket) => {
  console.log('User connected:', socket.id);
  socket.reported = new Set();
  broadcastOnlineCount();

  socket.on('find-match', (prefs) => findMatch(socket, prefs, 'video'));
  socket.on('find-text-match', (prefs) => findMatch(socket, prefs, 'text'));

  // WebRTC signaling relay
  socket.on('rtc-signal', (payload) => {
    if (socket.partner && payload && payload.data) {
      socket.partner.emit('rtc-signal', { from: socket.id, data: payload.data });
    }
  });

  socket.on('video-message', (text) => {
    const t = clean(text, 500);
    if (t && socket.partner && allowMsg(socket)) socket.partner.emit('video-message', t);
  });

  socket.on('text-message', (text) => {
    const t = clean(text, 500);
    if (t && socket.partner && allowMsg(socket)) socket.partner.emit('text-message', t);
  });

  // FIX: leaving also removes you from the waiting queues
  socket.on('leave', () => {
    dequeue(socket);
    unpair(socket, true);
  });

  // ---------- Report -> strikes -> ban ----------
  socket.on('report', (payload) => {
    const auto = !!(payload && payload.auto);
    const reason = 'nudity';
    const target = socket.partner;

    if (!target || !target.uid) {
      if (!auto) socket.emit('report-result', { ok: false, message: 'No active partner to report.' });
      return;
    }
    // FIX: one report per reporter per stranger, so one person cannot ban someone alone
    if (socket.reported.has(target.id)) {
      socket.emit('report-result', auto
        ? { ok: true, auto: true, duplicate: true }
        : { ok: false, message: 'You already reported this stranger.' });
      return;
    }
    socket.reported.add(target.id);

    if (getBan(target.uid)) {
      socket.emit('report-result', { ok: true, alreadyBanned: true, count: STRIKE_LIMIT });
      return;
    }

    const rec = mod.strikes[target.uid] || { count: 0, reasons: [] };
    rec.count += 1;
    rec.reasons.push({ reason, at: Date.now(), auto });
    rec.updated = Date.now();
    mod.strikes[target.uid] = rec;

    let banned = false;
    if (rec.count >= STRIKE_LIMIT) {
      mod.bans[target.uid] = { until: Date.now() + BAN_MS, reason, count: rec.count };
      banned = true;
    }
    saveMod();

    console.log(`Report (${reason}) against ${target.uid} - strike ${rec.count}/${STRIKE_LIMIT}${banned ? ' - BANNED 3 days' : ''}`);
    socket.emit('report-result', {
      ok: true, banned, alreadyBanned: false, auto,
      count: rec.count, strikesLeft: Math.max(0, STRIKE_LIMIT - rec.count)
    });

    if (banned) {
      // FIX: actually remove the banned user from the call
      target.emit('banned', { until: mod.bans[target.uid].until, reason, count: rec.count });
      unpair(socket, true);
      setTimeout(() => { try { target.disconnect(true); } catch (e) {} }, 300);
    }
  });

  socket.on('disconnect', () => {
    dequeue(socket);
    unpair(socket, true);
    broadcastOnlineCount();
    console.log('User disconnected:', socket.id);
  });
});

server.listen(PORT, () => {
  console.log(`Server running at http://localhost:${PORT}`);
  console.log(`Moderation: ${STRIKE_LIMIT} reports from different chats = ${BAN_MS / 86400000}-day ban`);
});
