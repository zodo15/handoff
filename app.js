/* Handoff — direct device-to-device file transfer.
   Files travel over an encrypted WebRTC data channel. The only thing that
   touches a server is the handshake (offer/answer/ICE), broadcast on a
   throwaway channel named after the pairing code and never stored. */

const SUPABASE_URL = 'https://qsxpttvcubticuxijlck.supabase.co';
const SUPABASE_KEY = 'sb_publishable_zUCLxWmmxrfr9UMBpWpVTg_rh6S6Zub';

const ICE = {
  iceServers: [{ urls: ['stun:stun.l.google.com:19302', 'stun:stun1.l.google.com:19302'] }]
};

const ALPHABET = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const CHUNK = 16 * 1024;
const HIGH_WATER = 4 * 1024 * 1024;
const LOW_WATER = 512 * 1024;

const $ = (id) => document.getElementById(id);
const S = {
  role: null, code: null, files: [],
  pc: null, dc: null, sig: null,
  incoming: [], current: null, sending: false, done: false, offered: false,
  icePending: [], totalSize: 0, totalGot: 0, wakeLock: null
};
window.S = S;

/* ── helpers ─────────────────────────────────────────── */

function fmtBytes(n) {
  if (n == null) return '';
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
  const b = new Uint8Array(8);
  crypto.getRandomValues(b);
  let out = '';
  for (let i = 0; i < 8; i++) out += ALPHABET[b[i] % 32];
  return out;
}

function normalizeCode(raw) {
  return (raw || '').toUpperCase().replace(/[^0-9A-Z]/g, '').replace(/[IL]/g, '1').replace(/O/g, '0').slice(0, 8);
}

function prettyCode(c) { return c ? c.slice(0, 4) + '-' + c.slice(4) : ''; }

function show(which) {
  ['home', 'staged', 'sendCode', 'receiveEntry', 'transfer'].forEach((id) => { $(id).hidden = id !== which; });
  window.scrollTo(0, 0);
}

function setPill(kind, text) {
  const p = $('statusPill');
  p.className = 'pill' + (kind ? ' ' + kind : '');
  $('statusText').textContent = text;
}

/* ── theme ───────────────────────────────────────────── */

function applyTheme(t) {
  if (t) document.documentElement.setAttribute('data-theme', t);
  try { localStorage.setItem('handoff-theme', t || ''); } catch (e) {}
}

function currentIsDark() {
  const set = document.documentElement.getAttribute('data-theme');
  if (set) return set === 'dark';
  return matchMedia('(prefers-color-scheme: dark)').matches;
}

/* ── signalling ──────────────────────────────────────── */

class Signal {
  constructor(code, onMessage, onClose) {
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
        this.joinRef = this.sendRaw('phx_join', { config: { broadcast: { self: false }, presence: { key: '' }, postgres_changes: [] } });
        this.beat = setInterval(() => { if (ws.readyState === 1) this.sendRaw('heartbeat', {}, 'phoenix'); }, 25000);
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

      ws.onclose = () => { clearInterval(this.beat); if (!this.closed) this.onClose && this.onClose(); };
      ws.onerror = () => { if (!settled) { settled = true; clearTimeout(timer); reject(new Error('Could not reach the pairing service.')); } };
    });
  }

  sendRaw(event, payload, topic) {
    const ref = String(++this.ref);
    try { this.ws.send(JSON.stringify({ topic: topic || this.topic, event, payload, ref })); } catch (e) {}
    return ref;
  }

  send(obj) {
    if (!this.ws || this.ws.readyState !== 1) return;
    this.sendRaw('broadcast', { type: 'broadcast', event: 'msg', payload: Object.assign({ from: this.me }, obj) });
  }

  close() { this.closed = true; clearInterval(this.beat); try { this.ws && this.ws.close(); } catch (e) {} }
}

/* ── peer ────────────────────────────────────────────── */

function newPeer() {
  const pc = new RTCPeerConnection(ICE);
  S.pc = pc;
  S.icePending = [];
  pc.onsignalingstatechange = () => { if (pc.remoteDescription && S.icePending && S.icePending.length) flushIce(); };
  pc.onicecandidate = () => {};
  pc.onconnectionstatechange = () => {
    const st = pc.connectionState;
    if (st === 'connected') { clearTimeout(S.watchdog); setPill('', 'Connected'); }
    if (st === 'failed') fail('Could not reach the other device. Try again on the same Wi-Fi.');
    if (st === 'disconnected') setPill('wait', 'Reconnecting');
  };
  return pc;
}

async function addIce(c) {
  if (!c) return;
  if (!S.pc) { (S.icePending = S.icePending || []).push(c); return; }
  if (!S.pc.remoteDescription) { S.icePending.push(c); return; }
  try { await S.pc.addIceCandidate(c); } catch (e) {}
}

function waitIce(pc, ms) {
  if (pc.iceGatheringState === 'complete') return Promise.resolve();
  return new Promise((res) => {
    const done = () => { if (pc.iceGatheringState === 'complete') { clearTimeout(t); pc.removeEventListener('icegatheringstatechange', done); res(); } };
    const t = setTimeout(res, ms || 3500);
    pc.addEventListener('icegatheringstatechange', done);
  });
}

async function flushIce() {
  const list = S.icePending || [];
  S.icePending = [];
  for (const c of list) { try { await S.pc.addIceCandidate(c); } catch (e) {} }
}

function wireChannel(dc) {
  S.dc = dc;
  dc.binaryType = 'arraybuffer';
  dc.bufferedAmountLowThreshold = LOW_WATER;
  dc.onopen = () => {
    clearTimeout(S.watchdog);
    setPill('', 'Connected');
    if (S.role === 'send') startSending();
  };
  dc.onclose = () => { if (!S.done) setPill('bad', 'Connection lost'); };
  dc.onmessage = onChannelMessage;
}

/* ── send ────────────────────────────────────────────── */

async function beginSend(files) {
  teardown();
  S.role = 'send';
  S.files = files;
  S.code = newCode();
  S.done = false;
  $('codeOut').textContent = prettyCode(S.code);
  $('sendStatus').textContent = 'Opening the connection…';
  $('qrWrap').hidden = true;
  $('showQr').textContent = 'QR code';
  show('sendCode');

  const sig = new Signal(S.code, onSignalMessage, () => { if (!S.done) $('sendStatus').textContent = 'Lost the pairing channel.'; });
  S.sig = sig;
  try { await sig.connect(); } catch (e) { fail(e.message); return; }

  $('sendStatus').textContent = 'Waiting for the other device…';
  sig.send({ t: 'here', role: 'send' });
  clearInterval(S.hereTimer);
  let tries = 0;
  S.hereTimer = setInterval(() => {
    if (S.dc && S.dc.readyState === 'open') { clearInterval(S.hereTimer); return; }
    if (++tries > 40) { clearInterval(S.hereTimer); return; }
    sig.send({ t: 'here', role: 'send' });
  }, 2500);
  armWatchdog();
}

async function makeOffer() {
  if (S.offered) return;
  S.offered = true;
  const pc = newPeer();
  const dc = pc.createDataChannel('handoff', { ordered: true });
  wireChannel(dc);
  $('sendStatus').textContent = 'Connecting…';
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  await waitIce(pc);
  S.sig.send({ t: 'offer', sdp: pc.localDescription });
}

function openTransfer(title, meta) {
  $('transferTitle').textContent = title;
  $('transferMeta').textContent = meta;
  $('barFill').style.width = '0%';
  $('progLabel').textContent = '0%';
  $('progDetail').textContent = '';
  $('transferList').innerHTML = '';
  $('transferActions').innerHTML = '';
  setPill('wait', 'Connected');
  show('transfer');
}

async function startSending() {
  S.sending = true;
  clearInterval(S.hereTimer);
  const dc = S.dc;
  const files = S.files;
  const total = files.reduce((a, f) => a + f.size, 0);
  openTransfer('Sending ' + files.length + (files.length === 1 ? ' file' : ' files'), 'Straight to the other device');
  renderFiles(files.map((f) => ({ name: f.name, size: f.size, type: f.type })));
  setPill('', 'Connected');
  requestWakeLock();
  const cancel = document.createElement('button');
  cancel.className = 'ghost';
  cancel.textContent = 'Cancel';
  cancel.onclick = reset;
  $('transferActions').appendChild(cancel);

  dc.send(JSON.stringify({ t: 'manifest', files: files.map((f, i) => ({ i, name: f.name, size: f.size, type: f.type || '' })) }));

  let sentTotal = 0;
  try {
    for (let i = 0; i < files.length; i++) {
      const f = files[i];
      dc.send(JSON.stringify({ t: 'start', i }));
      markRow(i, 'Sending', true);
      let off = 0;
      while (off < f.size) {
        if (dc.readyState !== 'open') throw new Error('closed');
        if (dc.bufferedAmount > HIGH_WATER) await drain(dc);
        const buf = await f.slice(off, off + CHUNK).arrayBuffer();
        dc.send(buf);
        off += buf.byteLength;
        sentTotal += buf.byteLength;
        paint(sentTotal, total, f.name);
      }
      dc.send(JSON.stringify({ t: 'end', i }));
      markRow(i, 'Sent');
    }
    dc.send(JSON.stringify({ t: 'all-done' }));
    setPill('', 'Sent');
    $('progDetail').textContent = 'Waiting for the other device to save';
  } catch (e) {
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
  try { if ('wakeLock' in navigator) S.wakeLock = await navigator.wakeLock.request('screen'); } catch (e) {}
}
function releaseWakeLock() {
  try { S.wakeLock && S.wakeLock.release(); } catch (e) {}
  S.wakeLock = null;
}

/* ── receive ─────────────────────────────────────────── */

async function beginReceive(code) {
  teardown();
  S.role = 'receive';
  S.code = code;
  S.done = false;
  S.incoming = [];
  S.totalSize = 0;
  S.totalGot = 0;
  $('recvHint').textContent = 'Looking for the other device…';
  $('connectBtn').disabled = true;
  $('connectBtn').textContent = 'Connecting…';

  const sig = new Signal(code, onSignalMessage, () => { if (!S.done) $('recvHint').textContent = 'Lost the pairing channel.'; });
  S.sig = sig;
  try { await sig.connect(); } catch (e) { receiveFail(e.message); return; }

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
  try { await pc.setRemoteDescription(sdp); } catch (e) { receiveFail('Could not set up the connection. Try again.'); return; }
  await flushIce();
  const answer = await pc.createAnswer();
  await pc.setLocalDescription(answer);
  await waitIce(pc);
  S.sig.send({ t: 'answer', sdp: pc.localDescription });
  $('recvHint').textContent = 'Connecting…';
}

function onChannelMessage(ev) {
  if (typeof ev.data === 'string') {
    let m;
    try { m = JSON.parse(ev.data); } catch (e) { return; }
    if (S.role === 'receive') receiveControl(m); else senderControl(m);
    return;
  }
  if (S.role === 'receive' && S.current) {
    S.current.parts.push(ev.data);
    S.current.received += ev.data.byteLength;
    S.totalGot += ev.data.byteLength;
    paint(S.totalGot, S.totalSize, S.current.name);
    if (S.current.received >= S.current.size) finishFile();
  }
}

function senderControl(m) {
  if (m.t === 'saved') {
    S.done = true;
    setPill('', 'Delivered');
    $('progDetail').textContent = 'Saved on the other device';
    toast('Delivered');
    releaseWakeLock();
  }
}

function receiveControl(m) {
  if (m.t === 'manifest') {
    S.incoming = m.files.map((f) => ({ i: f.i, name: f.name, size: f.size, type: f.type, parts: [], received: 0, blob: null }));
    S.totalSize = S.incoming.reduce((a, f) => a + f.size, 0);
    S.totalGot = 0;
    openTransfer('Receiving ' + S.incoming.length + (S.incoming.length === 1 ? ' file' : ' files'), 'From the other device, straight to this one');
    renderFiles(S.incoming);
    requestWakeLock();
    const cancel = document.createElement('button');
    cancel.className = 'ghost';
    cancel.textContent = 'Cancel';
    cancel.onclick = reset;
    $('transferActions').appendChild(cancel);
  }
  if (m.t === 'start') {
    const f = S.incoming[m.i];
    if (f) { S.current = f; markRow(m.i, 'Receiving', true); }
  }
  if (m.t === 'end' && S.current && S.current.received >= S.current.size) finishFile();
}

function finishFile() {
  const f = S.current;
  if (!f) return;
  f.blob = new Blob(f.parts, { type: f.type || 'application/octet-stream' });
  f.parts = [];
  S.current = null;
  markRow(f.i, 'Ready');
  if (S.incoming.every((x) => x.blob)) onAllReceived();
}

function onAllReceived() {
  S.done = true;
  setPill('', 'Received');
  paint(S.totalSize, S.totalSize, '');
  releaseWakeLock();
  renderSaveActions();
  if (S.dc && S.dc.readyState === 'open') S.dc.send(JSON.stringify({ t: 'saved' }));
}

/* ── signalling dispatch ─────────────────────────────── */

async function onSignalMessage(m) {
  if (m.t === 'here') {
    if (S.role === 'send') { if (!S.offered) makeOffer(); }
    return;
  }
  if (m.t === 'offer' && S.role === 'receive') { takeOffer(m.sdp); return; }
  if (m.t === 'answer' && S.role === 'send' && S.pc) {
    if (!S.pc.currentRemoteDescription) {
      try { await S.pc.setRemoteDescription(m.sdp); await flushIce(); } catch (e) {}
    }
    return;
  }
  if (m.t === 'ice') addIce(m.c);
}

/* ── rendering ───────────────────────────────────────── */

const ICONS = {
  image: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke-width="1.7"><rect x="3" y="5" width="18" height="14" rx="3"/><circle cx="8.5" cy="10" r="1.3"/><path d="m4 17 4.5-4.5 4 4L16 13l4 4"/></svg>',
  audio: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke-width="1.7"><path d="M9 18V6l10-2v12"/><circle cx="6.5" cy="18" r="2.5"/><circle cx="16.5" cy="16" r="2.5"/></svg>',
  file: '<svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke-width="1.7" stroke-linejoin="round"><path d="M6 3h7l5 5v13a1 1 0 0 1-1 1H6a1 1 0 0 1-1-1V4a1 1 0 0 1 1-1Z"/><path d="M13 3v5h5"/></svg>'
};

function iconFor(type, name) {
  const t = (type || '') + ' ' + (name || '');
  if (/audio|m4a|mp3|wav|aac|flac|opus/i.test(t)) return ICONS.audio;
  if (/image|heic|jpe?g|png|gif|webp|video|mov|mp4/i.test(t)) return ICONS.image;
  return ICONS.file;
}

function renderFiles(files) {
  const ul = $('transferList');
  ul.innerHTML = '';
  files.forEach((f, i) => {
    const li = document.createElement('li');
    li.dataset.i = i;
    li.innerHTML = '<span class="ico">' + iconFor(f.type, f.name) + '</span>' +
      '<span class="nm"></span><span class="sz"></span><span class="st muted"></span>';
    li.querySelector('.nm').textContent = f.name;
    li.querySelector('.sz').textContent = fmtBytes(f.size);
    li.querySelector('.st').textContent = 'Waiting';
    ul.appendChild(li);
  });
}

function markRow(i, text, working) {
  const li = $('transferList').querySelector('li[data-i="' + i + '"]');
  if (!li) return;
  const st = li.querySelector('.st');
  st.textContent = text;
  st.classList.toggle('muted', !!working);
}

function paint(done, total, name) {
  const pct = total ? Math.min(100, Math.round((done / total) * 100)) : 0;
  $('barFill').style.width = pct + '%';
  $('progLabel').textContent = pct + '%';
  $('progDetail').textContent = name ? fmtBytes(done) + ' of ' + fmtBytes(total) : fmtBytes(total);
}

function renderSaveActions() {
  const box = $('transferActions');
  box.innerHTML = '';
  const canFolder = !!window.showDirectoryPicker;
  if (canFolder) {
    const b = document.createElement('button');
    b.className = 'primary';
    b.textContent = 'Save all to a folder';
    b.onclick = saveAllFiles;
    box.appendChild(b);
  }
  const d = document.createElement('button');
  d.className = 'ghost';
  d.textContent = canFolder ? 'Done' : 'Done';
  d.onclick = reset;
  box.appendChild(d);

  S.incoming.forEach((f, i) => {
    const li = $('transferList').querySelector('li[data-i="' + i + '"]');
    if (!li) return;
    const st = li.querySelector('.st');
    if (st) st.remove();
    const b = document.createElement('button');
    b.className = 'save';
    b.textContent = 'Save';
    b.onclick = () => saveOne(f);
    li.appendChild(b);
  });
}

function downloadBlob(blob, name) {
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url; a.download = name; a.rel = 'noopener';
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
        let name = f.name, n = 1;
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
      setPill('', 'Saved');
      return;
    } catch (e) { if (e && e.name === 'AbortError') return; }
  }
  items.forEach((f, i) => setTimeout(() => saveOne(f), i * 700));
  toast('Choose where to put each file');
}

/* ── failures ────────────────────────────────────────── */

function armWatchdog() {
  clearTimeout(S.watchdog);
  S.watchdog = setTimeout(() => {
    if (S.dc && S.dc.readyState === 'open') return;
    const msg = S.role === 'receive'
      ? 'No device answered that code. Check it and try again.'
      : 'Still waiting. Is the other device on this code?';
    if (S.role === 'receive') receiveFail(msg); else { $('sendStatus').textContent = msg; }
  }, 60000);
}

function fail(msg) {
  S.done = true;
  releaseWakeLock();
  setPill('bad', 'Not connected');
  $('transferMeta').textContent = msg;
  const box = $('transferActions');
  box.innerHTML = '';
  const b = document.createElement('button');
  b.className = 'primary';
  b.textContent = 'Start over';
  b.onclick = reset;
  box.appendChild(b);
}

function receiveFail(msg) {
  $('recvHint').textContent = msg;
  $('connectBtn').disabled = false;
  $('connectBtn').textContent = 'Try again';
  clearInterval(S.hereTimer);
  try { S.sig && S.sig.close(); } catch (e) {}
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

function reset() {
  teardown();
  S.role = null; S.code = null; S.files = []; S.incoming = [];
  $('transferList').innerHTML = '';
  $('transferActions').innerHTML = '';
  $('codeInput').value = '';
  $('connectBtn').disabled = true;
  $('connectBtn').textContent = 'Connect';
  $('recvHint').textContent = 'It’s on their screen, eight characters.';
  $('qrWrap').hidden = true;
  $('showQr').textContent = 'QR code';
  if (location.hash) history.replaceState(null, '', location.pathname);
  show('home');
}

/* ── wiring ──────────────────────────────────────────── */

function openSheet() { $('sheetWrap').hidden = false; }
function closeSheet() { $('sheetWrap').hidden = true; }

function pickFile(accept) {
  closeSheet();
  const inp = document.createElement('input');
  inp.type = 'file';
  if (accept) inp.accept = accept;
  inp.multiple = true;
  inp.onchange = () => {
    const files = Array.from(inp.files || []);
    if (files.length) stageFiles(files);
  };
  inp.click();
}

function stageFiles(files) {
  S.files = files;
  const total = files.reduce((a, f) => a + f.size, 0);
  $('stagedMeta').textContent = files.length + (files.length === 1 ? ' file · ' : ' files · ') + fmtBytes(total);
  const ul = $('stagedList');
  ul.innerHTML = '';
  files.forEach((f) => {
    const li = document.createElement('li');
    li.innerHTML = '<span class="ico">' + iconFor(f.type, f.name) + '</span><span class="nm"></span><span class="sz"></span>';
    li.querySelector('.nm').textContent = f.name;
    li.querySelector('.sz').textContent = fmtBytes(f.size);
    ul.appendChild(li);
  });
  show('staged');
}

$('sendRow').onclick = openSheet;
$('sheetBg').onclick = closeSheet;
$('sheetCancel').onclick = closeSheet;
$('pickPhotos').onclick = () => pickFile('image/*,video/*');
$('pickFiles').onclick = () => pickFile('');

$('createBtn').onclick = () => { if (S.files.length) beginSend(S.files); };
$('clearBtn').onclick = () => { S.files = []; show('home'); };
$('sendBack').onclick = () => { teardown(); S.role = null; show('staged'); };
$('cancelSend').onclick = reset;
document.querySelectorAll('[data-back]').forEach((b) => { b.onclick = () => { teardown(); S.role = null; show('home'); }; });
$('recvRow').onclick = () => { show('receiveEntry'); setTimeout(() => $('codeInput').focus(), 250); };

$('codeInput').addEventListener('input', (e) => {
  const code = normalizeCode(e.target.value);
  e.target.value = code.length > 4 ? code.slice(0, 4) + '-' + code.slice(4) : code;
  $('connectBtn').disabled = code.length !== 8;
});

$('recvForm').addEventListener('submit', (e) => { e.preventDefault(); $('connectBtn').click(); });

$('connectBtn').onclick = () => {
  const code = normalizeCode($('codeInput').value);
  if (code.length !== 8) { $('recvHint').textContent = 'That code needs eight characters.'; return; }
  $('recvHint').textContent = 'Looking for the other device…';
  beginReceive(code);
};

$('copyLink').onclick = async () => {
  const link = location.origin + location.pathname + '#' + S.code;
  try { await navigator.clipboard.writeText(link); toast('Link copied'); } catch (e) { toast(link); }
};

$('showQr').onclick = () => {
  const wrap = $('qrWrap');
  if (wrap.hidden) {
    const link = location.origin + location.pathname + '#' + S.code;
    try {
      const qr = qrcode(0, 'M');
      qr.addData(link);
      qr.make();
      $('qr').innerHTML = qr.createSvgTag({ cellSize: 4, margin: 0, scalable: true });
    } catch (e) { $('qr').textContent = link; }
    wrap.hidden = false;
    $('showQr').textContent = 'Hide';
  } else {
    wrap.hidden = true;
    $('showQr').textContent = 'QR code';
  }
};

$('themeBtn').onclick = () => { applyTheme(currentIsDark() ? 'light' : 'dark'); };

window.addEventListener('hashchange', bootFromHash);
document.addEventListener('visibilitychange', () => {
  if (document.hidden && (S.sending || S.current)) toast('Keep this screen open');
});

function bootFromHash() {
  const code = normalizeCode((location.hash || '').replace('#', ''));
  if (code.length === 8) {
    if (S.role) reset();
    $('codeInput').value = prettyCode(code);
    $('connectBtn').disabled = false;
    show('receiveEntry');
    beginReceive(code);
    return true;
  }
  return false;
}

(function init() {
  try {
    const t = localStorage.getItem('handoff-theme');
    if (t === 'light' || t === 'dark') document.documentElement.setAttribute('data-theme', t);
  } catch (e) {}
  bootFromHash();
  if ('serviceWorker' in navigator) {
    window.addEventListener('load', () => { navigator.serviceWorker.register('sw.js').catch(() => {}); });
  }
})();
