/**
 * 静默房间服务：单端口提供静态页面 + WebSocket 实时在线状态同步。
 * 只同步「谁在房间」这种最轻量的信息，没有文字、语音、视频——纯粹知道有人在。
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3210;
const PUBLIC_DIR = path.join(__dirname, 'public');
const HOUR = 60 * 60 * 1000;
// 功能开关：稳定版设 FEATURE_NOTES=0 关闭留言；预览版设 1 开启
const FEATURE_NOTES = process.env.FEATURE_NOTES !== '0';

// ---------------------------------------------------------------------------
// 房间定义
// ---------------------------------------------------------------------------
const ROOMS = {
  quiet: { id: 'quiet', name: 'Quiet Corner', desc: 'No talking. Just sitting with other people.', icon: 'circle' },
  focus: { id: 'focus', name: 'Body Double Room', desc: 'One thing, one task, one small step.', icon: 'square' },
  gentle: { id: 'gentle', name: 'No Pressure', desc: 'Do a little, or do nothing. Both count.', icon: 'wave' },
};
const ROOM_IDS = Object.keys(ROOMS);

// 抽象头像（几何形 + 柔和配色，不用真人照片，保护隐私）
const AVATARS = [
  { shape: 'circle', color: '#7C93C9' }, { shape: 'square', color: '#C99B7C' },
  { shape: 'triangle', color: '#7FBFA0' }, { shape: 'diamond', color: '#B393C9' },
  { shape: 'circle', color: '#D9B26A' }, { shape: 'square', color: '#6FA8B5' },
  { shape: 'triangle', color: '#CE8E9B' }, { shape: 'diamond', color: '#8FA86A' },
  { shape: 'circle', color: '#9B8EC4' }, { shape: 'square', color: '#C4A07C' },
];

// 房间运行状态：roomId -> Map(clientId -> { avatar})
const rooms = {};
ROOM_IDS.forEach((id) => (rooms[id] = new Map()));

// 访问历史：用于「过去一小时有多少人来过」，真实记录，绝不造假
// { room, ts, cid }；心跳会刷新同一 cid 的最后出现时间
const visits = [];

function pruneVisits() {
  const cutoff = Date.now() - HOUR;
  for (let i = visits.length - 1; i >= 0; i--) {
    if (visits[i].ts < cutoff) visits.splice(i, 1);
  }
}

function recentCount(roomId) {
  pruneVisits();
  const seen = new Set();
  for (const v of visits) if (v.room === roomId) seen.add(v.cid);
  return seen.size;
}

// ---------------------------------------------------------------------------
// 留言墙：离开时可留一句话（异步痕迹，不是实时聊天，匿名，本地持久化）
// ---------------------------------------------------------------------------
const notesFile = path.join(__dirname, 'notes.json');
const notes = {};
ROOM_IDS.forEach((id) => (notes[id] = []));
try {
  const saved = JSON.parse(fs.readFileSync(notesFile, 'utf8'));
  for (const id of ROOM_IDS) if (Array.isArray(saved[id])) notes[id] = saved[id].slice(-40);
} catch (_) {}
let noteSeq = Date.now();
function saveNotes() {
  try { fs.writeFileSync(notesFile, JSON.stringify(notes), 'utf8'); } catch (_) {}
}
function addNote(roomId, text, avatarIdx, durationMs) {
  if (!FEATURE_NOTES) return;
  const t = String(text || '').trim().slice(0, 100);
  if (!t) return;
  const d = Number.isFinite(durationMs) && durationMs > 0 ? Math.round(durationMs / 1000) : 0; // 停留秒数
  notes[roomId].push({ id: ++noteSeq, text: t, ts: Date.now(), avatarIdx, stayed: d });
  if (notes[roomId].length > 40) notes[roomId] = notes[roomId].slice(-40);
  saveNotes();
}

function assignAvatar(roomId) {
  const used = new Set();
  for (const u of rooms[roomId].values()) used.add(u.avatarIdx);
  const free = AVATARS.map((_, i) => i).filter((i) => !used.has(i));
  const pool = free.length ? free : AVATARS.map((_, i) => i);
  return pool[Math.floor(Math.random() * pool.length)];
}

function publicUsers(roomId) {
  const out = [];
  for (const [cid, u] of rooms[roomId].entries()) {
    out.push({ cid, avatarIdx: u.avatarIdx, joinedAt: u.joinedAt || Date.now() });
  }
  return out;
}

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function broadcast(obj) {
  const data = JSON.stringify(obj);
  for (const client of wss.clients) if (client.readyState === 1) client.send(data);
}

function pushRoom(roomId) {
  broadcast({ type: 'room-state', room: roomId, users: publicUsers(roomId), recent: recentCount(roomId), notes: FEATURE_NOTES ? notes[roomId] : [], notesEnabled: FEATURE_NOTES });
}

function pushSummary() {
  const summary = ROOM_IDS.map((id) => ({ id, online: rooms[id].size, recent: recentCount(id) }));
  broadcast({ type: 'summary', rooms: summary });
}

// ---------------------------------------------------------------------------
// 静态文件
// ---------------------------------------------------------------------------
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon',
};

const server = http.createServer((req, res) => {
  let urlPath = decodeURIComponent(req.url.split('?')[0]);
  if (urlPath === '/') urlPath = '/index.html';
  const filePath = path.join(PUBLIC_DIR, path.normalize(urlPath).replace(/^(\.\.[\/\\])+/, ''));
  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not found');
      return;
    }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(filePath)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let roomId = null;
  let cid = null;

  // 新用户一连上就立刻补发当前全部房间状态，避免列表空白、看不到已在线的人
  send(ws, {
    type: 'summary',
    rooms: ROOM_IDS.map((id) => ({ id, online: rooms[id].size, recent: recentCount(id) })),
  });

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return; }

    if (msg.type === 'join') {
      const target = ROOMS[msg.room] ? msg.room : 'quiet';
      if (roomId && cid) { rooms[roomId].delete(cid); pushRoom(roomId); }
      roomId = target;
      cid = 'c_' + Math.random().toString(36).slice(2, 10);
      const avatarIdx = assignAvatar(roomId);
      rooms[roomId].set(cid, { avatarIdx, joinedAt: Date.now() });
      visits.push({ room: roomId, ts: Date.now(), cid });
      pushRoom(roomId);
      pushSummary();
      // joined 必须带上当前房间全部用户，否则后进者要等下一次 room-state 才看得见已在线的人
      send(ws, { type: 'joined', room: roomId, cid, avatarIdx, users: publicUsers(roomId), recent: recentCount(roomId), notes: FEATURE_NOTES ? notes[roomId] : [], notesEnabled: FEATURE_NOTES });
    } else if (msg.type === 'leave') {
      if (roomId && cid) {
        const u = rooms[roomId].get(cid);
        if (msg.note) {
          const stayed = u ? Date.now() - u.joinedAt : 0;
          addNote(roomId, msg.note, u ? u.avatarIdx : 0, stayed);
        }
        rooms[roomId].delete(cid);
        pushRoom(roomId);
      }
      roomId = null;
      cid = null;
      pushSummary();
      send(ws, { type: 'left' });
    } else if (msg.type === 'heartbeat' && roomId && cid) {
      // 刷新在场证明：更新该 cid 最近一次出现时间
      for (const v of visits) if (v.cid === cid) { v.ts = Date.now(); break; }
    }
  });

  ws.on('close', () => {
    if (roomId && cid) { rooms[roomId].delete(cid); pushRoom(roomId); pushSummary(); }
  });
});

// 定时清理过期访问记录
setInterval(pruneVisits, 60 * 1000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(`静默房间已启动：http://localhost:${PORT}`);
  console.log(`房间：${ROOM_IDS.join(', ')}`);
});
