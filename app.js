/* Body Doubling static edition: presence + timer only. No chat, no input channel between people.
   Presence and notes are synced through a public MQTT broker over WebSocket (no server needed). */
(function () {
  const AVATARS = [
    { shape: 'circle', color: '#8CA98A' }, { shape: 'square', color: '#C9A183' },
    { shape: 'triangle', color: '#7FB39C' }, { shape: 'diamond', color: '#AE97C0' },
    { shape: 'circle', color: '#D2AC6E' }, { shape: 'square', color: '#77A6AC' },
    { shape: 'triangle', color: '#CF949E' }, { shape: 'diamond', color: '#96AB78' },
    { shape: 'circle', color: '#A79AC2' }, { shape: 'square', color: '#C6A486' },
  ];
  const ROOM_NAMES = { quiet: 'Quiet Corner', focus: 'Body Double Room', gentle: 'No Pressure' };
  const ROOM_DESCS = {
    quiet: 'No talking. Just sitting with other people.',
    focus: 'One thing, one task, one small step.',
    gentle: 'Do a little, or do nothing. Both count.',
  };
  const ROOM_ORDER = ['quiet', 'focus', 'gentle'];

  // ---- transport config ----
  // Public MQTT broker, live messages only (retained messages are not reliable across the broker's cluster nodes)
  const MQTT_URL = 'wss://broker.emqx.io:8084/mqtt';
  const NS = 'startkit/v1';
  const PRESENCE_TTL = 30000; // a presence entry older than this is considered gone
  const MAX_NOTES = 40;

  const $ = (id) => document.getElementById(id);
  const lobby = $('lobby'), roomView = $('room');
  const conn = $('conn'), roomList = $('roomList');
  const presence = $('presence'), presenceCaption = $('presenceCaption');
  const timerEl = $('timer'), roomRecent = $('roomRecent');

  let client = null;
  let currentTopics = [];
  let myCid = null;
  let myAvatarIdx = 0;
  let myJoinedAt = 0;
  let currentRoom = null;
  let timerStart = null;
  let timerHandle = null;
  let heartbeatHandle = null;
  let presenceRefreshHandle = null;
  let tickHandle = null;
  let lastPresenceSig = '';
  let lastLobbySig = '';
  const notesEnabled = true;

  // presence: cid -> {cid, room, avatarIdx, joinedAt, ts}
  const presenceMap = new Map();
  // notes: room -> Map(id -> note)
  const notesMap = { quiet: new Map(), focus: new Map(), gentle: new Map() };

  function rand(n) { return Math.random().toString(36).slice(2, 2 + n); }

  // ---- SVG avatars ----
  function avatarSVG(idx, size) {
    const a = AVATARS[idx % AVATARS.length];
    const s = size || 30;
    const c = a.color;
    let shape;
    if (a.shape === 'circle') shape = `<circle cx="16" cy="16" r="9" fill="${c}"/>`;
    else if (a.shape === 'square') shape = `<rect x="7" y="7" width="18" height="18" rx="4" fill="${c}"/>`;
    else if (a.shape === 'triangle') shape = `<polygon points="16,6 27,26 5,26" fill="${c}"/>`;
    else shape = `<polygon points="16,5 27,16 16,27 5,16" fill="${c}"/>`;
    return `<svg width="${s}" height="${s}" viewBox="0 0 32 32" aria-hidden="true">${shape}</svg>`;
  }

  function miniAvatar(idx) {
    return `<span class="mini" style="display:inline-flex;width:30px;height:30px;border-radius:50%;background:#f3f1ea;align-items:center;justify-content:center;border:2px solid #fff;">${avatarSVG(idx, 20)}</span>`;
  }

  // ---- presence helpers ----
  function freshUsers(room) {
    const now = Date.now();
    const out = [];
    for (const p of presenceMap.values()) {
      if (!p || p.room !== room) continue;
      if (now - (p.ts || 0) > PRESENCE_TTL) continue;
      out.push({ cid: p.cid, avatarIdx: p.avatarIdx, joinedAt: p.joinedAt });
    }
    out.sort((a, b) => (a.joinedAt || 0) - (b.joinedAt || 0));
    return out;
  }

  function pickAvatar(room) {
    const used = new Set(freshUsers(room).map((u) => u.avatarIdx));
    const free = AVATARS.map((_, i) => i).filter((i) => !used.has(i));
    const pool = free.length ? free : AVATARS.map((_, i) => i);
    return pool[Math.floor(Math.random() * pool.length)];
  }

  // ---- mqtt connection ----
  const lobbyTopics = () => [`${NS}/presence/+`, `${NS}/notes/+`, `${NS}/ping`];
  const roomTopics = (room) => [`${NS}/presence/${room}`, `${NS}/notes/${room}`, `${NS}/ping`];

  function setConn(ok) {
    conn.textContent = ok ? 'Connected' : 'Disconnected · reconnecting';
    conn.className = 'conn ' + (ok ? 'online' : 'offline');
  }

  function ensureClient() {
    if (client) return client;
    const c = mqtt.connect(MQTT_URL, {
      clientId: 'sk_' + rand(12),
      clean: true,
      keepalive: 30,
      reconnectPeriod: 3000,
      connectTimeout: 12000,
    });
    client = c;
    c.on('connect', () => {
      setConn(true);
      currentTopics = [];
      applyTopics();
      if (currentRoom) {
        publishPresence();
        refreshPresenceIfChanged();
      } else {
        lastLobbySig = '';
        renderLobbyFromState();
      }
      publishPing(); // ask whoever is inside to re-announce presence and notes
    });
    c.on('reconnect', () => setConn(false));
    c.on('close', () => setConn(false));
    c.on('offline', () => setConn(false));
    c.on('error', () => {});
    c.on('message', (topic, payload) => onMessage(topic, payload.toString()));
    return c;
  }

  // subscribe / unsubscribe to match the current view (lobby or a room)
  function applyTopics() {
    if (!client || !client.connected) return;
    const topics = currentRoom ? roomTopics(currentRoom) : lobbyTopics();
    const toSub = topics.filter((t) => !currentTopics.includes(t));
    const toUnsub = currentTopics.filter((t) => !topics.includes(t));
    if (toSub.length) client.subscribe(toSub, { qos: 1 });
    if (toUnsub.length) client.unsubscribe(toUnsub);
    currentTopics = topics;
  }

  function publishPresence() {
    if (!client || !client.connected || !currentRoom || !myCid) return;
    const body = { cid: myCid, room: currentRoom, avatarIdx: myAvatarIdx, joinedAt: myJoinedAt, ts: Date.now() };
    client.publish(`${NS}/presence/${currentRoom}`, JSON.stringify(body), { qos: 1 });
    presenceMap.set(myCid, body);
  }

  // ask everyone currently in a room to re-announce themselves (and their notes)
  function publishPing() {
    if (!client || !client.connected) return;
    client.publish(`${NS}/ping`, JSON.stringify({ ask: true, from: myCid || null }), { qos: 1 });
  }

  function publishNotes(room, list) {
    if (!client || !client.connected) return;
    client.publish(`${NS}/notes/${room}`, JSON.stringify(list), { qos: 1 });
  }

  function onMessage(topic, text) {
    if (topic === `${NS}/ping`) return onPing(text);
    const parts = topic.split('/');
    // startkit/v1/<presence|notes>/<room>
    if (parts[0] !== 'startkit' || parts[1] !== 'v1') return;
    const kind = parts[2], room = parts[3];
    if (!ROOM_NAMES[room]) return;

    if (kind === 'presence') {
      let p = null;
      try { p = JSON.parse(text); } catch (_) { return; }
      if (!p || !p.cid) return;
      if (p.gone) presenceMap.delete(p.cid);
      else if (p.room === room) presenceMap.set(p.cid, p);
      if (currentRoom === room) refreshPresenceIfChanged();
      else if (!currentRoom) renderLobbyFromState();
    } else if (kind === 'notes') {
      let arr = null;
      try { arr = JSON.parse(text); } catch (_) { return; }
      if (!Array.isArray(arr)) return;
      let changed = false;
      for (const n of arr) {
        if (!n || n.id == null) continue;
        const k = String(n.id);
        if (!notesMap[room].has(k)) { notesMap[room].set(k, n); changed = true; }
      }
      trimNotes(room);
      if (changed) {
        if (currentRoom === room) {
          renderNotes(roomNotesList(room));
          renderPresence(freshUsers(room), notesMap[room].size);
          lastPresenceSig = JSON.stringify(freshUsers(room));
        } else if (!currentRoom) {
          renderLobbyFromState();
        }
      }
    }
  }

  function onPing(text) {
    let msg = null;
    try { msg = JSON.parse(text); } catch (_) { return; }
    if (!msg || !msg.ask) return;
    if (!currentRoom || !myCid) return;
    if (msg.from && msg.from === myCid) return;
    publishPresence();
    const list = roomNotesList(currentRoom);
    if (list.length) publishNotes(currentRoom, list);
  }

  function roomNotesList(room) {
    return Array.from(notesMap[room].values()).sort((a, b) => (a.ts || 0) - (b.ts || 0));
  }

  function trimNotes(room) {
    const m = notesMap[room];
    if (m.size <= MAX_NOTES) return;
    const arr = Array.from(m.values()).sort((a, b) => (a.ts || 0) - (b.ts || 0));
    const excess = arr.slice(0, arr.length - MAX_NOTES);
    for (const n of excess) m.delete(String(n.id));
  }

  function refreshPresenceIfChanged() {
    if (!currentRoom) return;
    const users = freshUsers(currentRoom);
    const sig = JSON.stringify(users);
    if (sig === lastPresenceSig) return;
    lastPresenceSig = sig;
    renderPresence(users, notesMap[currentRoom].size);
  }

  // periodic housekeeping: drop stale presence (closed tabs), refresh view when something changed
  function tick() {
    const now = Date.now();
    let dropped = false;
    for (const [cid, p] of presenceMap) {
      if (now - (p.ts || 0) > PRESENCE_TTL) { presenceMap.delete(cid); dropped = true; }
    }
    if (currentRoom) refreshPresenceIfChanged();
    else if (dropped) renderLobbyFromState();
  }

  // ---- lobby ----
  function renderLobbyFromState() {
    const rooms = ROOM_ORDER.map((id) => ({ id, online: freshUsers(id).length, notes: notesMap[id].size }));
    const sig = JSON.stringify(rooms);
    if (sig === lastLobbySig) return;
    lastLobbySig = sig;
    renderLobby(rooms);
  }

  function renderLobby(rooms) {
    const map = {};
    (rooms || []).forEach((r) => (map[r.id] = r));
    roomList.innerHTML = ROOM_ORDER.map((id) => {
      const r = map[id] || { online: 0, notes: 0 };
      const online = r.online || 0;
      const notes = r.notes || 0;
      const liveClass = online > 0 ? 'rc-live' : 'rc-live empty';
      const peopleLine = online > 0
        ? `<div class="rc-avatars">${Array.from({ length: Math.min(online, 6) }, (_, i) => miniAvatar(i)).join('')}${online > 6 ? `<span style="font-size:12px;color:#a0a99b;margin-left:8px;">+${online - 6}</span>` : ''}</div>`
        : `<div class="rc-avatars" style="color:#a9b0a3;font-size:13px;">No one right now. You can be the first to just sit here.</div>`;
      return `
        <div class="room-card" data-room="${id}">
          <div class="rc-head"><span class="${liveClass}"></span><h3>${ROOM_NAMES[id]}</h3></div>
          <p class="rc-desc">${ROOM_DESCS[id]}</p>
          ${peopleLine}
          <div class="rc-stats">
            <span class="rc-online">${online} here now</span>
            <span>${notes} ${notes === 1 ? 'note' : 'notes'} left here</span>
          </div>
          <button class="rc-enter" type="button">Start</button>
        </div>`;
    }).join('');

    roomList.querySelectorAll('.room-card').forEach((card) => {
      const enter = () => joinRoom(card.dataset.room);
      card.addEventListener('click', enter);
      card.querySelector('.rc-enter').addEventListener('click', (e) => { e.stopPropagation(); enter(); });
    });
  }

  function joinRoom(id) {
    const room = ROOM_NAMES[id] ? id : 'quiet';
    ensureClient();
    myAvatarIdx = pickAvatar(room);
    myCid = 'c_' + rand(10);
    myJoinedAt = Date.now();
    currentRoom = room;
    applyTopics();
    if (client.connected) {
      publishPresence();
      publishPing();
    }
    enterRoomUI(room);
  }

  // ---- room ----
  function enterRoomUI(room) {
    applyFeatureFlags();
    showRoom();
    lastPresenceSig = '';
    renderNotes(roomNotesList(room));
    renderPresence(freshUsers(room), notesMap[room].size);
    startTimer();
    if (!heartbeatHandle) {
      heartbeatHandle = setInterval(() => { publishPresence(); }, 8000);
    }
  }

  function showRoom() {
    lobby.classList.add('hidden');
    roomView.classList.remove('hidden');
    $('roomName').textContent = ROOM_NAMES[currentRoom];
    $('roomDesc').textContent = ROOM_DESCS[currentRoom];
  }

  function showLobby() {
    roomView.classList.add('hidden');
    lobby.classList.remove('hidden');
  }

  function personStayed(joinedAt) {
    return formatStayed((Date.now() - (joinedAt || Date.now())) / 1000);
  }

  function renderPresence(users, notesCount) {
    users = users || [];
    if (users.length === 0) {
      presence.innerHTML = `<div class="presence-empty"><div class="big">Just you for now</div><div>That's okay. You can still sit here a while.</div></div>`;
      if (presenceRefreshHandle) { clearInterval(presenceRefreshHandle); presenceRefreshHandle = null; }
    } else {
      presence.innerHTML = users.map((u) => `
        <div class="person ${u.cid === myCid ? 'me' : ''}">
          <span class="avatar-ring">${avatarSVG(u.avatarIdx, 34)}</span>
          <span class="who">${u.cid === myCid ? 'you' : 'someone'}</span>
          <span class="person-time" data-joined="${u.joinedAt || Date.now()}">◷ ${personStayed(u.joinedAt)}</span>
        </div>`).join('');
      startPresenceRefresh();
    }
    const others = Math.max(users.length - 1, 0);
    presenceCaption.textContent = others > 0
      ? `${others} other ${others === 1 ? 'person is' : 'people are'} here too, quietly doing their own thing`
      : 'You can see each other, without saying a word';
    const n = notesCount || 0;
    roomRecent.textContent = `${n} ${n === 1 ? 'note' : 'notes'} left here by people who came before`;
  }

  // refresh each person's stayed time every second (based on joinedAt)
  function startPresenceRefresh() {
    if (presenceRefreshHandle) clearInterval(presenceRefreshHandle);
    presenceRefreshHandle = setInterval(() => {
      presence.querySelectorAll('.person-time').forEach((el) => {
        const joinedAt = Number(el.dataset.joined) || Date.now();
        el.textContent = '◷ ' + personStayed(joinedAt);
      });
    }, 1000);
  }

  // ---- feature flag: hide note UI on the stable build ----
  function applyFeatureFlags() {
    const wrap = document.querySelector('.notes-wrap');
    if (wrap) wrap.style.display = notesEnabled ? '' : 'none';
  }

  // ---- notes wall (plain text to prevent injection) ----
  function timeAgo(ts) {
    const diff = Date.now() - (ts || Date.now());
    const min = Math.floor(diff / 60000);
    if (min < 1) return 'just now';
    if (min < 60) return min + ' min ago';
    const h = Math.floor(min / 60);
    if (h < 24) return h + ' h ago';
    return Math.floor(h / 24) + ' d ago';
  }

  // format stayed seconds; minimum 1 minute
  function formatStayed(sec) {
    sec = Number(sec) || 0;
    const min = Math.max(1, Math.floor(sec / 60));
    if (min < 60) return `stayed ${min} min`;
    const h = Math.floor(min / 60);
    const rest = min % 60;
    return rest ? `stayed ${h} h ${rest} min` : `stayed ${h} h`;
  }

  function renderNotes(notes) {
    const list = $('noteList');
    if (!list) return;
    const items = (notes || []).slice(-12).reverse(); // most recent 12, newest on top
    if (items.length === 0) {
      list.innerHTML = `<div class="note-empty">No notes yet. You can be the first to leave one.</div>`;
      return;
    }
    list.innerHTML = '';
    items.forEach((n) => {
      const row = document.createElement('div');
      row.className = 'note-item';
      const av = document.createElement('span');
      av.className = 'note-av';
      av.innerHTML = avatarSVG(n.avatarIdx, 22);
      const body = document.createElement('div');
      body.className = 'note-body';
      const text = document.createElement('div');
      text.className = 'note-text';
      text.textContent = n.text; // plain text only
      const meta = document.createElement('div');
      meta.className = 'note-meta';
      meta.textContent = 'someone · ' + timeAgo(n.ts);
      body.appendChild(text);
      if (n.stayed != null) {
        const badge = document.createElement('span');
        badge.className = 'note-stayed';
        badge.textContent = '◷ ' + formatStayed(n.stayed);
        body.appendChild(badge);
      }
      body.appendChild(meta);
      row.appendChild(av);
      row.appendChild(body);
      list.appendChild(row);
    });
  }

  // ---- forward-only timer (no countdown, no pressure) ----
  function startTimer() {
    clearTimer();
    timerStart = Date.now();
    timerHandle = setInterval(() => {
      const sec = Math.floor((Date.now() - timerStart) / 1000);
      const m = String(Math.floor(sec / 60)).padStart(2, '0');
      const s = String(sec % 60).padStart(2, '0');
      timerEl.textContent = `${m}:${s}`;
    }, 1000);
  }
  function clearTimer() { if (timerHandle) { clearInterval(timerHandle); timerHandle = null; } }

  // ---- leave flow (optional note) ----
  const modal = $('leaveModal');
  const noteInput = $('noteInput');

  function openLeaveModal() {
    noteInput.value = '';
    $('noteCount').textContent = '0';
    modal.classList.remove('hidden');
    setTimeout(() => noteInput.focus(), 50);
  }
  function closeLeaveModal() { modal.classList.add('hidden'); }

  function doLeave(note) {
    const room = currentRoom, cid = myCid;

    closeLeaveModal();
    clearTimer();
    if (heartbeatHandle) { clearInterval(heartbeatHandle); heartbeatHandle = null; }
    if (presenceRefreshHandle) { clearInterval(presenceRefreshHandle); presenceRefreshHandle = null; }
    lastPresenceSig = '';
    timerEl.textContent = '00:00';

    if (client && client.connected && room && cid) {
      if (note) {
        const id = String(Date.now()) + rand(3);
        const obj = {
          id,
          text: String(note).trim().slice(0, 100),
          ts: Date.now(),
          avatarIdx: myAvatarIdx,
          stayed: Math.max(0, Math.round((Date.now() - myJoinedAt) / 1000)),
        };
        notesMap[room].set(String(id), obj);
        publishNotes(room, [obj]);
      }
      client.publish(`${NS}/presence/${room}`, JSON.stringify({ cid, room, gone: true }), { qos: 1 });
      presenceMap.delete(cid);
    }

    currentRoom = null;
    myCid = null;
    showLobby();
    applyTopics();
    lastLobbySig = '';
    renderLobbyFromState();
  }

  noteInput.addEventListener('input', () => {
    $('noteCount').textContent = noteInput.value.length;
  });

  // ---- events ----
  $('backBtn').addEventListener('click', () => {
    if (notesEnabled) openLeaveModal();
    else doLeave('');
  });
  $('closeModal').addEventListener('click', closeLeaveModal);
  modal.addEventListener('click', (e) => { if (e.target === modal) closeLeaveModal(); });
  $('leaveOnly').addEventListener('click', () => doLeave(''));
  $('leaveWithNote').addEventListener('click', () => doLeave(noteInput.value.trim()));
  $('resetTimer').addEventListener('click', startTimer);

  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && !modal.classList.contains('hidden')) closeLeaveModal();
  });

  window.addEventListener('pagehide', () => {
    try {
      if (client && client.connected && currentRoom && myCid) {
        client.publish(`${NS}/presence/${currentRoom}`, JSON.stringify({ cid: myCid, room: currentRoom, gone: true }), { qos: 1 });
      }
    } catch (_) {}
  });

  // debug handle (harmless)
  window.__sk = {
    presenceMap, notesMap,
    get room() { return currentRoom; },
    get me() { return myCid; },
    get connected() { return !!(client && client.connected); },
  };

  ensureClient();
  tickHandle = setInterval(tick, 3000);
})();
