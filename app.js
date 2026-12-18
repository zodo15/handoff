/* Handoff — direct device-to-device file transfer.
   Files travel over an encrypted WebRTC data channel. The only thing that
   touches a server is the handshake (offer/answer/ICE), which is broadcast on
   a throwaway channel named after the pairing code and never stored. */

const SUPABASE_URL = 'https://qsxpttvcubticuxijlck.supabase.co';
const SUPABASE_KEY = 'sb_publishable_zUCLxWmmxrfr9UMBpWpVTg_rh6S6Zub';

const ICE = {
  iceServers: [
    { urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }
  ]
};

const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const CHUNK = 16 * 1024;
const HIGH_WATER = 4 * 1024 * 1024;
const LOW_WATER = 512 * 1024;

const $ = (id) => document.getElementById(id);
const S = {
  role: null,
  code: null,
  files: [],
  pc: null,
  dc: null,
  sig: null,
  incoming: [],
  current: null,
  sending: false,
  wakeLock: null,
  done: false
};

window.S = S;

/* ── small helpers ─────────────────────────────────────── */

function fmtBytes(n) {
  if (!n && n !== 0) return '';
  if (n < 1024) return n + ' B';
  const u = ['KB', 'MB', 'GB'];
  let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < u.length - 1);
  return (n < 10 ? n.toFixed(1) : Math.round(n)) + ' ' + u[i];
}

let toastTimer;
function toast(msg) {
  const t = $('toast');
  t.textContent = msg;
  t.classList.add('on');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => t.classList.remove('on'), 2400);
}

function newCode() {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  let out = '';
  for (let i = 0; i < 8; i++) out += ALPHABET[bytes[i] % 32];
  return out;
}

function normalizeCode(raw) {
  const cleaned = (raw || '')
    .toUpperCase()
    .replace(/[^0-9A-Z]/g, '')
    .replace(/[IL]/g, '1')
    .replace(/O/g, '0');
  return cleaned.slice(0, 8);
}

function prettyCode(code) {
  if (!code) return '········';
  return code.slice(0, 4) + '-' + code.slice(4);
}

function setStatus(kind, text) {
  const el = $('status');
  el.className = 'status' + (kind ? ' ' + kind : '');
  $('statusText').textContent = text;
}

function showScreen(which) {
  $('home').hidden = which !== 'home';
  $('session').hidden = which !== 'session';
  window.scrollTo({ top: 0, behavior: 'instant' in window ? 'instant' : 'auto' });
}

/* ── signalling over a throwaway realtime channel ───────── */

class Signal {
  constructor(code, onMessage, onClose) {
    this.code = code;
    this.topic = 'realtime:handoff-' + code.toLowerCase();
    this.me = Math.random().toString(36).slice(2, 10);
    this.ref = 0;
    this.onMessage = onMessage;
    this.onClose = onClose;
    this.closed = false;
  }

  connect() {
    const url = SUPABASE_URL.replace(/^http/, 'ws') + '/realtime/v1/websocket?apikey=' + encodeURIComponent(SUPABASE_KEY) + '&vsn=1.0.0';
    return new Promise((resolve, reject) => {
      let settled = false;
      const ws = new WebSocket(url);
      this.ws = ws;
      const timer = setTimeout(() => {
        if (!settled) { settled = true; try { ws.close(); } catch (e) {} reject(new Error('The pairing channel did not answer.')); }
      }, 12000);

      ws.onopen = () => {
        this.joinRef = this.sendRaw('phx_join', {
          config: { broadcast: { self: false }, presence: { key: '' }, postgres_changes: [] }
        });
        this.beat = setInterval(() => {
          if (ws.readyState === 1) this.sendRaw('heartbeat', {}, 'phoenix');
        }, 25000);
      };

      ws.onmessage = (ev) => {
        let m;
        try { m = JSON.parse(ev.data); } catch (e) { return; }
        if (m.event === 'phx_reply' && m.ref === this.joinRef && !settled) {
          settled = true;
          clearTimeout(timer);
          if (m.payload && m.payload.status === 'ok') resolve();
          else reject(new Error('Could not open the pairing channel.'));
          return;
        }
        if (m.event === 'broadcast' && m.payload && m.payload.payload) {
          const p = m.payload.payload;
          if (p && p.from !== this.me) this.onMessage(p);
        }
      };

      ws.onclose = () => {
        clearInterval(this.beat);
        if (!this.closed) this.onClose && this.onClose();
      };
      ws.onerror = () => {
        if (!settled) { settled = true; clearTimeout(timer); reject(new Error('Could not reach the pairing service.')); }
      };
    });
  }

  sendRaw(event, payload, topic) {
    const ref = String(++this.ref);
    try {
      this.ws.send(JSON.stringify({ topic: topic || this.topic, event, payload, ref }));
    } catch (e) {}
    return ref;
  }

  send(obj) {
    if (!this.ws || this.ws.readyState !== 1) return;
    this.sendRaw('broadcast', { type: 'broadcast', event: 'msg', payload: Object.assign({ from: this.me }, obj) });
  }

  close() {
    this.closed = true;
    clearInterval(this.beat);
    try { this.ws && this.ws.close(); } catch (e) {}
  }
}

/* ── peer plumbing ─────────────────────────────────────── */

function newPeer() {
  const pc = new RTCPeerConnection(ICE);
  S.pc = pc;
  S.icePending = S.icePending || [];
  pc.onsignalingstatechange = () => { if (pc.remoteDescription && S.icePending && S.icePending.length) flushIce(); };
  pc.onicecandidate = (e) => {
    if (!e.candidate || !pc.localDescription) return;
    S.sig && S.sig.send({ t: 'ice', c: e.candidate.toJSON() });
  };
  pc.onconnectionstatechange = () => {
    const st = pc.connectionState;
    if (st === 'connected') setStatus('live', 'Connected');
    if (st === 'failed') fail('Could not reach the other device. Both devices need a network that allows a direct connection — same Wi-Fi is the reliable way.');
    if (st === 'disconnected') setStatus('work', 'Connection is struggling…');
  };
  return pc;
}

async function addIce(c) {
  if (!c) return;
  if (!S.pc) { (S.icePending = S.icePending || []).push(c); return; }
  if (!S.pc.remoteDescription || !S.pc.remoteDescription.type) { S.icePending.push(c); return; }
  try { await S.pc.addIceCandidate(c); } catch (e) {}
}

async function flushIce() {
  const list = S.icePending || [];
  S.icePending = S.icePending || [];
  for (const c of list) { try { await S.pc.addIceCandidate(c); } catch (e) {} }
}

function wireChannel(dc) {
  S.dc = dc;
  dc.binaryType = 'arraybuffer';
  dc.bufferedAmountLowThreshold = LOW_WATER;
  dc.onopen = () => {
    clearTimeout(S.watchdog);
    setStatus('live', 'Connected');
    if (S.role === 'send') startSending();
  };
  dc.onclose = () => {
    if (!S.done) setStatus('bad', 'The other device closed the connection.');
  };
  dc.onmessage = onChannelMessage;
}

function teardown() {
  clearInterval(S.hereTimer);
  clearTimeout(S.watchdog);
  try { S.dc && S.dc.close(); } catch (e) {}
  try { S.pc && S.pc.close(); } catch (e) {}
  try { S.sig && S.sig.close(); } catch (e) {}
  S.pc = null; S.dc = null; S.sig = null;
  S.offered = false; S.icePending = []; S.current = null; S.done = false; S.sending = false;
  releaseWakeLock();
}

/* ── sender ────────────────────────────────────────────── */

async function beginSend(files) {
  teardown();
  S.role = 'send';
  S.files = files;
  S.code = newCode();
  S.done = false;
  showScreen('session');
  renderSession();
  setStatus('work', 'Opening a pairing channel…');

  const sig = new Signal(S.code, onSignalMessage, () => {
    if (!S.done) setStatus('bad', 'Lost the pairing channel.');
  });
  S.sig = sig;

  try {
    await sig.connect();
  } catch (e) {
    fail(e.message);
    return;
  }

  armWatchdog();
  setStatus('work', 'Waiting for the other device…');
  sig.send({ t: 'here', role: 'send' });
  clearInterval(S.hereTimer);
  let tries = 0;
  S.hereTimer = setInterval(() => {
    if (S.dc && S.dc.readyState === 'open') { clearInterval(S.hereTimer); return; }
    if (++tries > 40) { clearInterval(S.hereTimer); return; }
    sig.send({ t: 'here', role: 'send' });
  }, 2500);
}

async function makeOffer() {
  if (S.offered) return;
  S.offered = true;
  const pc = newPeer();
  const dc = pc.createDataChannel('handoff', { ordered: true });
  wireChannel(dc);
  setStatus('work', 'Connecting…');
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  S.sig.send({ t: 'offer', sdp: pc.localDescription });
}

async function startSending() {
  S.sending = true;
  clearInterval(S.hereTimer);
  const dc = S.dc;
  const files = S.files;
  const total = files.reduce((a, f) => a + f.size, 0);
  $('progressWrap').hidden = false;
  $('codeBlock').hidden = true;
  $('qrWrap').hidden = true;
  requestWakeLock();

  dc.send(JSON.stringify({ t: 'manifest', files: files.map((f, i) => ({ i, name: f.name, size: f.size, type: f.type || '' })) }));

  let sentTotal = 0;
  try {
    for (let i = 0; i < files.length; i++) {
      const f = files[i];
      dc.send(JSON.stringify({ t: 'start', i }));
      markRow('sessList', i, 'Sending');
      let off = 0;
      while (off < f.size) {
        if (dc.readyState !== 'open') throw new Error('closed');
        if (dc.bufferedAmount > HIGH_WATER) await drain(dc);
        const buf = await f.slice(off, off + CHUNK).arrayBuffer();
        dc.send(buf);
        off += buf.byteLength;
        sentTotal += buf.byteLength;
        paintProgress(sentTotal, total, f.name);
      }
      dc.send(JSON.stringify({ t: 'end', i }));
      markRow('sessList', i, 'Sent');
    }
    dc.send(JSON.stringify({ t: 'all-done' }));
    setStatus('live', 'All files sent');
    $('progDetail').textContent = 'Waiting for the other device to save';
  } catch (e) {
    console.error('send failed', e);
    if (!S.done) fail('The transfer stopped part-way. Try again on the same Wi-Fi.');
  }
}

function drain(dc) {
  return new Promise((resolve) => {
    const done = () => { dc.removeEventListener('bufferedamountlow', done); resolve(); };
    dc.addEventListener('bufferedamountlow', done);
    setTimeout(done, 4000);
  });
}

async function requestWakeLock() {
  try {
    if ('wakeLock' in navigator) S.wakeLock = await navigator.wakeLock.request('screen');
  } catch (e) {}
}

/* ── receiver ──────────────────────────────────────────── */

async function beginReceive(code) {
  teardown();
  S.role = 'receive';
  S.code = code;
  S.done = false;
  S.incoming = [];
  showScreen('session');
  renderSession();
  setStatus('work', 'Looking for the other device…');

  const sig = new Signal(code, onSignalMessage, () => {
    if (!S.done) setStatus('bad', 'Lost the pairing channel.');
  });
  S.sig = sig;

  try {
    await sig.connect();
  } catch (e) {
    fail(e.message);
    return;
  }

  armWatchdog();
  const announce = () => sig.send({ t: 'here', role: 'recv' });
  announce();
  let tries = 0;
  clearInterval(S.hereTimer);
  S.hereTimer = setInterval(() => {
    if (S.pc && S.pc.remoteDescription) { clearInterval(S.hereTimer); return; }
    if (++tries > 40) { clearInterval(S.hereTimer); return; }
    announce();
  }, 2500);
}

async function takeOffer(sdp) {
  if (S.pc) return;
  const pc = newPeer();
  pc.ondatachannel = (e) => wireChannel(e.channel);
  try { await pc.setRemoteDescription(sdp); } catch (e) { fail('Could not set up the connection. Try again.'); return; }
  await flushIce();
  const answer = await pc.createAnswer();
  await pc.setLocalDescription(answer);
  S.sig.send({ t: 'answer', sdp: pc.localDescription });
  setStatus('work', 'Connecting…');
}

function onChannelMessage(ev) {
  const dc = S.dc;
  if (typeof ev.data === 'string') {
    let m;
    try { m = JSON.parse(ev.data); } catch (e) { return; }
    if (S.role === 'receive') receiveControl(m);
    else senderControl(m);
    return;
  }
  if (S.role === 'receive' && S.current) {
    S.current.parts.push(ev.data);
    S.current.received += ev.data.byteLength;
    S.totalGot += ev.data.byteLength;
    paintProgress(S.totalGot, S.totalSize, S.current.name);
    if (S.current.received >= S.current.size) finishFile();
  }
}

function senderControl(m) {
  if (m.t === 'saved') {
    S.done = true;
    setStatus('live', 'Delivered');
    $('progDetail').textContent = 'Saved on the other device';
    toast('Delivered');
    releaseWakeLock();
  }
  if (m.t === 'progress' && m.i != null) {
    // receiver progress for a file, shown as a subtle note
  }
}

function receiveControl(m) {
  if (m.t === 'manifest') {
    S.incoming = m.files.map((f) => ({ i: f.i, name: f.name, size: f.size, type: f.type, parts: [], received: 0, blob: null }));
    S.totalSize = S.incoming.reduce((a, f) => a + f.size, 0);
    S.totalGot = 0;
    $('codeBlock').hidden = true;
    $('qrWrap').hidden = true;
    $('progressWrap').hidden = false;
    renderFiles('sessList', S.incoming, 'recv');
    setStatus('work', 'Receiving…');
    requestWakeLock();
  }
  if (m.t === 'start') {
    const f = S.incoming[m.i];
    if (f) { S.current = f; markRow('sessList', m.i, 'Receiving'); }
  }
  if (m.t === 'end' && S.current && S.current.received >= S.current.size) {
    finishFile();
  }
}

function finishFile() {
  const f = S.current;
  if (!f) return;
  f.blob = new Blob(f.parts, { type: f.type || 'application/octet-stream' });
  f.parts = [];
  S.current = null;
  markRow('sessList', f.i, 'Ready');
  if (S.incoming.every((x) => x.blob)) onAllReceived();
}

function onAllReceived() {
  S.done = true;
  setStatus('live', 'All files received');
  paintProgress(S.totalSize, S.totalSize, '');
  renderSaveActions();
  releaseWakeLock();
  if (S.dc && S.dc.readyState === 'open') S.dc.send(JSON.stringify({ t: 'saved' }));
}

function releaseWakeLock() {
  try { S.wakeLock && S.wakeLock.release(); } catch (e) {}
  S.wakeLock = null;
}

/* ── signalling dispatch ───────────────────────────────── */

async function onSignalMessage(m) {
  if (m.t === 'here') {
    if (S.role === 'send') { if (!S.offered) makeOffer(); }
    else if (!S.pc) { /* keep announcing */ }
    return;
  }
  if (m.t === 'offer' && S.role === 'receive') { takeOffer(m.sdp); return; }
  if (m.t === 'answer' && S.role === 'send' && S.pc) {
    if (!S.pc.currentRemoteDescription) {
      await S.pc.setRemoteDescription(m.sdp);
      await flushIce();
    }
    return;
  }
  if (m.t === 'ice') { addIce(m.c); }
}

/* ── ui ────────────────────────────────────────────────── */

function armWatchdog() {
  clearTimeout(S.watchdog);
  S.watchdog = setTimeout(() => {
    if (S.dc && S.dc.readyState === 'open') return;
    setStatus('bad', S.role === 'receive'
      ? 'No device answered that code. Check it and try again.'
      : 'Still waiting. Is the other device on the same code?');
  }, 60000);
}

function fail(msg) {
  setStatus('bad', msg);
  S.done = true;
  releaseWakeLock();
  const actions = $('sessActions');
  actions.innerHTML = '';
  const again = document.createElement('button');
  again.className = 'btn primary';
  again.textContent = 'Start over';
  again.onclick = reset;
  actions.appendChild(again);
}

function reset() {
  clearInterval(S.hereTimer);
  clearTimeout(S.watchdog);
  S.sig && S.sig.close();
  try { S.pc && S.pc.close(); } catch (e) {}
  Object.assign(S, {
    role: null, code: null, files: [], pc: null, dc: null, sig: null,
    incoming: [], current: null, sending: false, done: false, offered: false, icePending: []
  });
  releaseWakeLock();
  $('staged').hidden = true;
  $('drop').hidden = false;
  $('sendList').innerHTML = '';
  $('sessList').innerHTML = '';
  $('sessActions').innerHTML = '';
  $('progressWrap').hidden = true;
  $('codeBlock').hidden = false;
  $('qrWrap').hidden = true;
  $('recvErr').hidden = true;
  $('codeInput').value = '';
  showScreen('home');
}

function paintProgress(done, total, name) {
  const pct = total ? Math.min(100, Math.round((done / total) * 100)) : 0;
  $('barFill').style.width = pct + '%';
  $('progLabel').textContent = pct + '%';
  $('progDetail').textContent = name ? name + ' · ' + fmtBytes(done) + ' of ' + fmtBytes(total) : fmtBytes(total);
}

function renderFiles(listId, files, mode) {
  const ul = $(listId);
  ul.innerHTML = '';
  files.forEach((f, idx) => {
    const li = document.createElement('li');
    li.dataset.i = idx;
    const name = document.createElement('span');
    name.className = 'fname';
    name.textContent = f.name;
    const size = document.createElement('span');
    size.className = 'fsize';
    size.textContent = fmtBytes(f.size);
    li.append(name, size);
    if (mode === 'recv') {
      const st = document.createElement('span');
      st.className = 'fstate';
      st.textContent = 'Waiting';
      li.appendChild(st);
      li.dataset.state = 'waiting';
    }
    ul.appendChild(li);
  });
}

function markRow(listId, i, text) {
  const li = $(listId).querySelector('li[data-i="' + i + '"]');
  if (!li) return;
  let st = li.querySelector('.fstate');
  if (!st) { st = document.createElement('span'); st.className = 'fstate'; li.appendChild(st); }
  st.textContent = text;
}

function renderSaveActions() {
  const box = $('sessActions');
  box.innerHTML = '';
  const canFolder = !!window.showDirectoryPicker;
  if (canFolder) {
    const saveAll = document.createElement('button');
    saveAll.className = 'btn primary';
    saveAll.textContent = 'Save all to a folder';
    saveAll.onclick = saveAllFiles;
    box.appendChild(saveAll);
  }
  const again = document.createElement('button');
  again.className = 'btn quiet';
  again.textContent = canFolder ? 'Done' : 'Done — clear this list';
  again.onclick = reset;
  box.appendChild(again);

  // every finished file gets its own save control
  const ul = $('sessList');
  S.incoming.forEach((f, i) => {
    const li = ul.querySelector('li[data-i="' + i + '"]');
    if (!li) return;
    const st = li.querySelector('.fstate');
    if (!st) return;
    st.remove();
    const btn = document.createElement('button');
    btn.className = 'btn small quiet';
    btn.textContent = 'Save';
    btn.onclick = () => saveOne(f);
    li.appendChild(btn);
  });
  if (!canFolder) $('sessFoot').textContent = 'Tap Save on each file. On iPhone it goes into Files → Downloads.';
}

function downloadBlob(blob, name) {
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = name;
  a.rel = 'noopener';
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 60000);
}

function saveOne(f) { if (f.blob) downloadBlob(f.blob, f.name); }

async function saveAllFiles() {
  const items = S.incoming.filter((f) => f.blob);
  if (!items.length) return;
  if (window.showDirectoryPicker) {
    try {
      const dir = await window.showDirectoryPicker({ mode: 'readwrite', id: 'handoff' });
      for (const f of items) {
        let name = f.name;
        let n = 1;
        for (;;) {
          try { await dir.getFileHandle(name); name = f.name.replace(/(\.[^.]+)?$/, ' (' + (++n) + ')$1'); }
          catch (e) { break; }
        }
        const fh = await dir.getFileHandle(name, { create: true });
        const w = await fh.createWritable();
        await w.write(f.blob);
        await w.close();
      }
      toast('Saved to the folder you picked');
      setStatus('live', 'Saved');
      return;
    } catch (e) {
      if (e && e.name === 'AbortError') return;
    }
  }
  items.forEach((f, i) => setTimeout(() => saveOne(f), i * 700));
  toast('Choose where to put each file');
}

function renderSession() {
  $('sessTag').textContent = S.role === 'send' ? 'Send' : 'Receive';
  $('sessTag').className = 'tag ' + (S.role === 'send' ? 'send' : 'recv');
  $('codeOut').textContent = prettyCode(S.code);
  $('sessActions').innerHTML = '';
  $('progressWrap').hidden = true;
  $('codeBlock').hidden = false;
  $('qrWrap').hidden = true;
  $('sessList').innerHTML = '';
  $('sessFoot').textContent = S.role === 'send'
    ? 'Keep this tab open until the other device has the files. The code stops working the moment you close it.'
    : 'Keep this tab open while the files arrive.';
  const cancel = document.createElement('button');
  cancel.className = 'btn quiet small';
  cancel.textContent = 'Cancel';
  cancel.onclick = reset;
  const row = document.createElement('div');
  row.className = 'row';
  row.appendChild(cancel);
  $('sessActions').appendChild(row);

  if (S.role === 'send') renderFiles('sessList', S.files, 'send');
}

function buildQr() {
  const link = location.origin + location.pathname + '#' + S.code;
  try {
    const qr = qrcode(0, 'M');
    qr.addData(link);
    qr.make();
    $('qr').innerHTML = qr.createSvgTag({ cellSize: 4, margin: 0, scalable: true });
  } catch (e) {
    $('qr').textContent = link;
  }
}

/* ── wiring ────────────────────────────────────────────── */

function handleFiles(fileList) {
  const files = Array.from(fileList || []).filter((f) => f && f.size >= 0);
  if (!files.length) return;
  S.files = files;
  $('drop').hidden = true;
  $('staged').hidden = false;
  renderFiles('sendList', files, 'send');
  $('sendHint').textContent = files.length + (files.length === 1 ? ' file ready' : ' files ready');
}

$('pickPhotos').addEventListener('click', () => {
  const inp = document.createElement('input');
  inp.type = 'file';
  inp.accept = 'image/*,video/*';
  inp.multiple = true;
  inp.onchange = () => handleFiles(inp.files);
  inp.click();
});

$('pickFiles').addEventListener('click', () => {
  const inp = document.createElement('input');
  inp.type = 'file';
  inp.multiple = true;
  inp.onchange = () => handleFiles(inp.files);
  inp.click();
});

$('clearBtn').addEventListener('click', () => {
  S.files = [];
  $('staged').hidden = true;
  $('drop').hidden = false;
  $('sendList').innerHTML = '';
  $('sendHint').textContent = 'Pick what you want to move';
});

$('createBtn').addEventListener('click', () => {
  if (!S.files.length) return;
  beginSend(S.files);
});

$('recvForm').addEventListener('submit', (e) => {
  e.preventDefault();
  const code = normalizeCode($('codeInput').value);
  if (code.length !== 8) {
    $('recvErr').textContent = 'That code needs 8 characters.';
    $('recvErr').hidden = false;
    return;
  }
  $('recvErr').hidden = true;
  beginReceive(code);
});

$('codeInput').addEventListener('input', (e) => {
  const raw = e.target.value;
  const code = normalizeCode(raw);
  e.target.value = code.length > 4 ? code.slice(0, 4) + '-' + code.slice(4) : code;
  if (code.length === 8) $('connectBtn').focus();
});

$('copyLink').addEventListener('click', async () => {
  const link = location.origin + location.pathname + '#' + S.code;
  try {
    await navigator.clipboard.writeText(link);
    toast('Link copied');
  } catch (e) {
    toast(link);
  }
});

$('showQr').addEventListener('click', () => {
  const wrap = $('qrWrap');
  if (wrap.hidden) { buildQr(); wrap.hidden = false; $('showQr').textContent = 'Hide QR'; }
  else { wrap.hidden = true; $('showQr').textContent = 'QR'; }
});

$('themeBtn').addEventListener('click', () => {
  const cur = document.documentElement.getAttribute('data-theme');
  const dark = cur ? cur === 'dark' : matchMedia('(prefers-color-scheme: dark)').matches;
  const next = dark ? 'light' : 'dark';
  document.documentElement.setAttribute('data-theme', next);
  try { localStorage.setItem('handoff-theme', next); } catch (e) {}
});

// drag & drop
['dragenter', 'dragover'].forEach((ev) => {
  window.addEventListener(ev, (e) => { e.preventDefault(); $('drop').classList.add('over'); });
});
['dragleave', 'drop'].forEach((ev) => {
  window.addEventListener(ev, (e) => { e.preventDefault(); if (ev === 'drop' || e.target === document.body) $('drop').classList.remove('over'); });
});
window.addEventListener('drop', (e) => {
  e.preventDefault();
  $('drop').classList.remove('over');
  if (e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files.length) handleFiles(e.dataTransfer.files);
});

// deep link #CODE
function bootFromHash() {
  const h = (location.hash || '').replace('#', '');
  const code = normalizeCode(h);
  if (code.length === 8) {
    if (S.role) reset();
    $('codeInput').value = code.slice(0, 4) + '-' + code.slice(4);
    beginReceive(code);
    return true;
  }
  return false;
}

window.addEventListener('hashchange', () => { bootFromHash(); });

document.addEventListener('visibilitychange', () => {
  if (document.hidden && (S.sending || S.current)) toast('Keep this screen open');
});

window.addEventListener('beforeunload', (e) => {
  if (S.sending || S.current) { e.preventDefault(); e.returnValue = ''; }
});

(function init() {
  try {
    const t = localStorage.getItem('handoff-theme');
    if (t) document.documentElement.setAttribute('data-theme', t);
  } catch (e) {}
  bootFromHash();
  if ('serviceWorker' in navigator) {
    window.addEventListener('load', () => {
      navigator.serviceWorker.register('sw.js').catch(() => {});
    });
  }
})();
