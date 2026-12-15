/* Quiet Room front-end: presence + timer only. No chat, no input channel between people. */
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

  const $ = (id) => document.getElementById(id);
  const lobby = $('lobby'), roomView = $('room');
  const conn = $('conn'), roomList = $('roomList');
  const presence = $('presence'), presenceCaption = $('presenceCaption');
  const timerEl = $('timer'), roomRecent = $('roomRecent');

  let ws = null;
  let myCid = null;
  let currentRoom = null;
  let timerStart = null;
  let timerHandle = null;
  let heartbeatHandle = null;
  let presenceRefreshHandle = null;
  let notesEnabled = true; // set by server; false on the stable build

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

  // ---- connection ----
  function connect() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${proto}//${location.host}`);

    ws.onopen = () => {
      conn.textContent = 'Connected';
      conn.className = 'conn online';
    };
    ws.onclose = () => {
      conn.textContent = 'Disconnected · reconnecting';
      conn.className = 'conn offline';
      clearTimer();
      if (heartbeatHandle) { clearInterval(heartbeatHandle); heartbeatHandle = null; }
      if (presenceRefreshHandle) { clearInterval(presenceRefreshHandle); presenceRefreshHandle = null; }
      setTimeout(connect, 1500);
    };
    ws.onerror = () => {};
    ws.onmessage = (e) => {
      let msg;
      try { msg = JSON.parse(e.data); } catch (_) { return; }
      handle(msg);
    };
  }

  function send(obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }

  let pendingRoomState = null; // fallback: a broadcast may arrive before joined — keep it

  function handle(msg) {
    if (msg.type === 'summary') {
      renderLobby(msg.rooms);
    } else if (msg.type === 'joined') {
      myCid = msg.cid;
      currentRoom = msg.room;
      notesEnabled = msg.notesEnabled !== false;
      applyFeatureFlags();
      showRoom();
      // render everyone already in the room right away (so later arrivals see earlier ones)
      renderPresence(msg.users, msg.recent);
      startTimer();
      renderNotes(msg.notes);
      if (pendingRoomState && pendingRoomState.room === currentRoom) {
        renderPresence(pendingRoomState.users, pendingRoomState.recent);
        pendingRoomState = null;
      }
      if (!heartbeatHandle) heartbeatHandle = setInterval(() => send({ type: 'heartbeat' }), 30000);
    } else if (msg.type === 'room-state') {
      if (msg.room === currentRoom) {
        renderPresence(msg.users, msg.recent);
        renderNotes(msg.notes);
      } else if (!currentRoom) {
        pendingRoomState = msg;
      }
    } else if (msg.type === 'left') {
      // handled locally
    }
  }

  // ---- lobby ----
  function renderLobby(rooms) {
    const map = {};
    (rooms || []).forEach((r) => (map[r.id] = r));
    roomList.innerHTML = ROOM_ORDER.map((id) => {
      const r = map[id] || { online: 0, recent: 0 };
      const online = r.online || 0;
      const recent = r.recent || 0;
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
            <span>${recent} in the last hour</span>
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
    send({ type: 'join', room: id });
  }

  // ---- room ----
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

  function renderPresence(users, recent) {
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
    roomRecent.textContent = `${recent} ${recent === 1 ? 'person' : 'people'} spent time here in the last hour`;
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
    send({ type: 'leave', note: note || '' });
    closeLeaveModal();
    clearTimer();
    if (heartbeatHandle) { clearInterval(heartbeatHandle); heartbeatHandle = null; }
    if (presenceRefreshHandle) { clearInterval(presenceRefreshHandle); presenceRefreshHandle = null; }
    pendingRoomState = null;
    timerEl.textContent = '00:00';
    myCid = null;
    currentRoom = null;
    showLobby();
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

  connect();
})();
