// Baton dashboard. Renders the snapshots the server pushes over a WebSocket.
// Everything that comes from the server is inserted with textContent or
// createTextNode, never as HTML.
'use strict';

const $ = (id) => document.getElementById(id);
const SVG = 'http://www.w3.org/2000/svg';

// ---------- small DOM helpers ----------

function h(tag, props, ...children) {
  const el = document.createElement(tag);
  if (props) {
    for (const [k, v] of Object.entries(props)) {
      if (v == null || v === false) continue;
      if (k === 'class') el.className = v;
      else if (k === 'text') el.textContent = v;
      else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
      else el.setAttribute(k, v === true ? '' : String(v));
    }
  }
  for (const c of children.flat()) if (c != null && c !== false) el.append(c);
  return el;
}

function s(tag, attrs, ...children) {
  const el = document.createElementNS(SVG, tag);
  if (attrs) for (const [k, v] of Object.entries(attrs)) if (v != null) el.setAttribute(k, String(v));
  for (const c of children.flat()) if (c != null) el.append(c);
  return el;
}

function setText(el, text) {
  text = String(text);
  if (el.textContent !== text) el.textContent = text;
}

// reconcile keeps one element per key, so buttons survive the frequent
// re-renders and clicks on them are never lost.
function reconcile(parent, items, keyOf, create, update) {
  const existing = new Map();
  for (const el of parent.children) existing.set(el.dataset.key, el);
  let prev = null;
  for (const item of items) {
    const key = String(keyOf(item));
    let el = existing.get(key);
    let fresh = false;
    if (el) existing.delete(key);
    else { el = create(item); el.dataset.key = key; fresh = true; }
    update(el, item, fresh);
    const next = prev ? prev.nextSibling : parent.firstChild;
    if (el !== next) parent.insertBefore(el, next);
    prev = el;
  }
  for (const el of existing.values()) el.remove();
}

// ---------- icons (constant path data) ----------

const ICONS = {
  good: 'M8 1a7 7 0 1 0 0 14A7 7 0 0 0 8 1Zm3.3 5.2-3.9 4.4a.8.8 0 0 1-1.2 0L4.7 9a.8.8 0 1 1 1.2-1.1l.9 1 3.3-3.8a.8.8 0 1 1 1.2 1.1Z',
  warning: 'M8.9 1.6a1 1 0 0 0-1.8 0L.6 13.4A1 1 0 0 0 1.5 15h13a1 1 0 0 0 .9-1.6L8.9 1.6ZM8 5a.8.8 0 0 1 .8.8v3.4a.8.8 0 0 1-1.6 0V5.8A.8.8 0 0 1 8 5Zm0 6a1 1 0 1 1 0 2 1 1 0 0 1 0-2Z',
  serious: 'M7.3.9a1 1 0 0 1 1.4 0l6.4 6.4a1 1 0 0 1 0 1.4l-6.4 6.4a1 1 0 0 1-1.4 0L.9 8.7a1 1 0 0 1 0-1.4L7.3.9ZM8 4.2a.8.8 0 0 0-.8.8v3.4a.8.8 0 0 0 1.6 0V5a.8.8 0 0 0-.8-.8Zm0 6a1 1 0 1 0 0 2 1 1 0 0 0 0-2Z',
  critical: 'M8 1a7 7 0 1 0 0 14A7 7 0 0 0 8 1Zm2.8 8.7a.8.8 0 1 1-1.1 1.1L8 9.1l-1.7 1.7a.8.8 0 1 1-1.1-1.1L6.9 8 5.2 6.3a.8.8 0 0 1 1.1-1.1L8 6.9l1.7-1.7a.8.8 0 0 1 1.1 1.1L9.1 8l1.7 1.7Z',
  neutral: 'M8 3a5 5 0 1 0 0 10A5 5 0 0 0 8 3Zm0 1.8a3.2 3.2 0 1 1 0 6.4 3.2 3.2 0 0 1 0-6.4Z',
  dot: 'M8 4a4 4 0 1 0 0 8 4 4 0 0 0 0-8Z',
  star: 'M8 1.2l2 4.3 4.7.5-3.5 3.2 1 4.6L8 11.5l-4.2 2.3 1-4.6L1.3 6l4.7-.5L8 1.2Z',
  bolt: 'M9.5 1 3 9h4l-1 6 6.5-8h-4l1-6Z',
  pause: 'M4 2.5h3v11H4zM9 2.5h3v11H9z',
  play: 'M4 2.5v11l9-5.5-9-5.5Z',
  clock: 'M8 1a7 7 0 1 0 0 14A7 7 0 0 0 8 1Zm.8 3.5v3.2l2.3 1.4a.8.8 0 1 1-.8 1.4L7.6 8.9A.8.8 0 0 1 7.2 8.2V4.5a.8.8 0 0 1 1.6 0Z',
  shield: 'M8 1 2 3.3v4.2c0 3.6 2.6 6.4 6 7.5 3.4-1.1 6-3.9 6-7.5V3.3L8 1Z',
  snow: 'M7.2 1h1.6v3.1l2.2-2.2 1.1 1.1-3.3 3.3v.9h.9l3.3-3.3 1.1 1.1-2.2 2.2H15v1.6h-3.1l2.2 2.2-1.1 1.1-3.3-3.3h-.9v.9l3.3 3.3-1.1 1.1-2.2-2.2V15H7.2v-3.1L5 14.1 3.9 13l3.3-3.3v-.9h-.9L3 12.1 1.9 11l2.2-2.2H1V7.2h3.1L1.9 5 3 3.9l3.3 3.3h.9v-.9L3.9 3 5 1.9l2.2 2.2V1Z',
};

function icon(name) {
  return s('svg', { class: 'icon', viewBox: '0 0 16 16', 'aria-hidden': 'true' }, s('path', { d: ICONS[name] }));
}

// setBadge fills a badge with an icon in the tone's colour and a text label:
// status never rides on colour alone.
function setBadge(el, tone, iconName, label) {
  const sig = tone + '|' + iconName + '|' + label;
  if (el.dataset.sig === sig) return;
  el.dataset.sig = sig;
  el.className = el.className.replace(/\btone-\S+/g, '').trim() + ' tone-' + tone;
  el.replaceChildren(icon(iconName), document.createTextNode(label));
}

function badge(tone, iconName, label) {
  const el = h('span', { class: 'badge' });
  setBadge(el, tone, iconName, label);
  return el;
}

// ---------- formatting ----------

const nf = new Intl.NumberFormat('en-US');
const cf = new Intl.NumberFormat('en-US', { notation: 'compact', maximumFractionDigits: 1 });
const money = new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' });
const fmtCount = (n) => (Math.abs(n) < 10000 ? nf.format(n) : cf.format(n));

function fmtDur(ms) {
  ms = Math.max(0, ms);
  if (ms < 10000) return (ms / 1000).toFixed(1) + 's';
  const sec = Math.round(ms / 1000);
  if (sec < 60) return sec + 's';
  const m = Math.floor(sec / 60);
  if (m < 60) return m + 'm ' + (sec % 60) + 's';
  const hr = Math.floor(m / 60);
  if (hr < 48) return hr + 'h ' + (m % 60) + 'm';
  return Math.floor(hr / 24) + 'd';
}

function fmtClock(t, ms) {
  const d = new Date(t);
  const base = d.toLocaleTimeString('en-GB', { hour12: false });
  return ms ? base + '.' + String(d.getMilliseconds()).padStart(3, '0') : base;
}

// The server sends its own clock (the database's) with every snapshot, so
// ages and countdowns do not depend on this machine's clock.
let clockOffset = 0;
const serverNow = () => Date.now() + clockOffset;

function relative(t) {
  const d = Date.parse(t) - serverNow();
  if (Math.abs(d) < 500) return 'now';
  return d > 0 ? 'in ' + fmtDur(d) : fmtDur(-d) + ' ago';
}

// Elements with data-since / data-until / data-rel are refreshed by tick().
function live(el, mode, t) {
  el.dataset[mode] = t;
  tickEl(el);
  return el;
}
function tickEl(el) {
  const now = serverNow();
  if (el.dataset.since) setText(el, fmtDur(now - Date.parse(el.dataset.since)));
  else if (el.dataset.until) {
    const left = Date.parse(el.dataset.until) - now;
    setText(el, left > 0 ? fmtDur(left) : 'expired');
  } else if (el.dataset.rel) setText(el, relative(el.dataset.rel));
}
function tick() {
  for (const el of document.querySelectorAll('[data-since],[data-until],[data-rel]')) tickEl(el);
  for (const node of nodeEls.values()) node.updateTimers();
}

// ---------- API ----------

const tokenKey = 'baton-token';
let pendingAfterToken = null;

async function api(method, path, body) {
  const headers = {};
  const token = sessionStorage.getItem(tokenKey);
  if (token) headers.Authorization = 'Bearer ' + token;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const res = await fetch(path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
  if (res.status === 401) {
    const err = new Error('A token is required');
    err.unauthorized = true;
    throw err;
  }
  const data = res.status === 204 ? null : await res.json().catch(() => null);
  if (!res.ok) throw new Error((data && data.error) || res.statusText);
  return data;
}

// act runs a state-changing call, asking for a token first if the server
// wants one, and reports the outcome in a toast.
async function act(label, method, path, body) {
  try {
    const out = await api(method, path, body);
    toast(label);
    return out;
  } catch (err) {
    if (err.unauthorized) {
      pendingAfterToken = () => act(label, method, path, body);
      openTokenDialog();
    } else {
      toast(err.message, true);
    }
    return null;
  }
}

function toast(message, error) {
  const el = h('div', { class: 'toast' + (error ? ' error' : ''), text: message });
  $('toasts').append(el);
  setTimeout(() => el.remove(), error ? 6000 : 3000);
}

function openTokenDialog() {
  $('token-input').value = '';
  $('token-dialog').showModal();
}

// ---------- vocabularies ----------

const EVENT_KINDS = {
  enqueued: ['Enqueued', 'neutral', 'dot'],
  claimed: ['Claimed', 'neutral', 'play'],
  succeeded: ['Succeeded', 'good', 'good'],
  failed: ['Attempt failed', 'warning', 'warning'],
  dead_lettered: ['Dead-lettered', 'critical', 'critical'],
  released: ['Released', 'neutral', 'pause'],
  retried: ['Retried', 'neutral', 'play'],
  cancelled: ['Cancelled', 'neutral', 'neutral'],
  lease_expired: ['Lease expired', 'serious', 'serious'],
  fence_rejected: ['Stale write refused', 'warning', 'shield'],
  node_started: ['Node started', 'good', 'good'],
  node_returned: ['Node returned', 'good', 'good'],
  node_draining: ['Node draining', 'warning', 'warning'],
  node_stopped: ['Node stopped', 'neutral', 'neutral'],
  node_lost: ['Node lost', 'critical', 'critical'],
  leader_elected: ['Leader elected', 'accent', 'star'],
  leader_resigned: ['Leader resigned', 'neutral', 'star'],
  chaos: ['Chaos', 'critical', 'bolt'],
};
const eventKind = (k) => EVENT_KINDS[k] || [k, 'neutral', 'dot'];

const JOB_STATES = {
  scheduled: ['Waiting', 'neutral', 'clock'],
  available: ['Ready', 'neutral', 'dot'],
  running: ['Running', 'accent', 'play'],
  retryable: ['Retrying', 'warning', 'warning'],
  succeeded: ['Succeeded', 'good', 'good'],
  dead: ['Dead letter', 'critical', 'critical'],
  cancelled: ['Cancelled', 'neutral', 'neutral'],
};

const NODE_STATES = {
  active: ['Active', 'good', 'good'],
  draining: ['Draining', 'warning', 'warning'],
  stopped: ['Stopped', 'neutral', 'neutral'],
  lost: ['Lost', 'critical', 'critical'],
};

// ---------- connection ----------

let snap = null;
let ws = null;
let retryDelay = 500;
let lastMessage = 0;

function setConn(state) {
  const el = $('conn');
  const [tone, ic, label] = {
    live: ['good', 'good', 'Live'],
    connecting: ['neutral', 'neutral', 'Connecting…'],
    reconnecting: ['warning', 'warning', 'Reconnecting…'],
  }[state];
  el.className = 'pill tone-' + tone;
  el.replaceChildren(icon(ic), h('span', { text: label }));
  $('main').classList.toggle('stale', state !== 'live' && snap !== null);
}

function connect() {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  ws = new WebSocket(proto + '//' + location.host + '/api/v1/ws');
  ws.onopen = () => { retryDelay = 500; };
  ws.onmessage = (e) => {
    lastMessage = Date.now();
    let data;
    try { data = JSON.parse(e.data); } catch { return; }
    if (data.type !== 'snapshot') return;
    setConn('live');
    render(data);
  };
  ws.onclose = () => {
    ws = null;
    setConn('reconnecting');
    setTimeout(connect, retryDelay);
    retryDelay = Math.min(retryDelay * 2, 8000);
  };
}

// The server pushes at least once a second; a silent socket is a dead one.
setInterval(() => {
  if (ws && ws.readyState === WebSocket.OPEN && lastMessage && Date.now() - lastMessage > 5000) {
    lastMessage = 0;
    ws.close();
  }
}, 1000);

// ---------- render ----------

function render(data) {
  snap = data;
  clockOffset = Date.parse(data.now) - Date.now();
  setText($('version'), data.version || '');
  $('enqueue-demo').hidden = !data.demo;
  $('token-btn').hidden = !data.auth;
  renderLeader(data);
  renderGuarantees(data);
  renderTiles(data);
  renderNodes(data);
  renderThroughput();
  renderJobs();
  renderSchedules(data);
  renderEvents();
  refreshDrawer();
}

function renderLeader(data) {
  const el = $('leader');
  const l = data.leader;
  if (l && l.valid) {
    el.className = 'pill tone-accent';
    el.replaceChildren(icon('star'), h('span', { text: 'Leader ' + l.node_id + ' · term ' + l.term }));
  } else {
    el.className = 'pill tone-warning';
    el.replaceChildren(icon('warning'), h('span', { text: l ? 'Leader lease expired (term ' + l.term + ')' : 'No leader yet' }));
  }
}

function renderGuarantees(data) {
  const g = data.guarantees;
  $('guarantees').hidden = !g;
  if (!g) return;
  const holds = g.duplicates === 0 && g.missing === 0 && g.orphans === 0 && g.ledger_cents === g.expected_cents;
  if (holds) setBadge($('g-status'), 'good', 'good', g.pending === 0 && g.transfers > 0 ? 'Holding · all finished' : 'Holding');
  else setBadge($('g-status'), 'critical', 'critical', 'Violated');

  setText($('g-done'), fmtCount(g.succeeded));
  setText($('g-done-label'), (holds ? 'transfers completed, each applied exactly once' : 'transfers completed') +
    ' · ' + nf.format(g.transfers) + ' enqueued');

  const parts = [
    ['Succeeded', g.succeeded, 'fill-1'],
    ['In flight', g.pending, 'fill-muted'],
    ['Dead or cancelled', g.failed, 'fill-2'],
  ];
  const total = Math.max(1, g.transfers);
  const bar = $('g-bar');
  bar.replaceChildren(...parts.filter((p) => p[1] > 0).map(([, v, cls]) => {
    const seg = h('span', { class: cls });
    seg.style.flex = String(v / total);
    return seg;
  }));
  bar.setAttribute('aria-label', parts.map(([n, v]) => n + ' ' + v).join(', '));
  $('g-legend').replaceChildren(...parts.map(([name, v, cls]) =>
    h('li', null, h('span', { class: 'swatch ' + cls }), h('span', { text: name }), h('span', { class: 'value', text: nf.format(v) }))));

  const keyFigure = (el, n, what) => {
    el.replaceChildren(icon(n === 0 ? 'good' : 'critical'), document.createTextNode(nf.format(n)));
    el.className = n === 0 ? 'tone-good' : 'tone-critical';
    el.title = n === 0 ? 'No ' + what : n + ' ' + what;
  };
  keyFigure($('g-dup'), g.duplicates + g.orphans, 'transfers applied twice or without completing');
  keyFigure($('g-lost'), g.missing, 'completed transfers without a ledger row');
  setText($('g-ledger'), money.format(g.ledger_cents / 100));
  setText($('g-expected'), g.ledger_cents === g.expected_cents
    ? 'matches the completed transfers'
    : 'expected ' + money.format(g.expected_cents / 100));
  setText($('g-rescued'), nf.format(g.rescued));
  setText($('g-fence'), nf.format(g.fence_rejections));
  setText($('g-elections'), nf.format(g.leader_elections));
  setText($('g-nodes-lost'), nf.format(g.nodes_lost));
}

function renderTiles(data) {
  const st = data.stats;
  setText($('t-ready'), fmtCount(st.ready));
  setText($('t-running'), fmtCount(st.running));
  setText($('t-retrying'), fmtCount(st.retrying));
  setText($('t-dead'), fmtCount(st.dead));
  setText($('t-succeeded'), fmtCount(st.succeeded));
  const ready = data.jobs.ready || [];
  const oldest = ready.length ? ready.reduce((a, j) => (j.run_at < a ? j.run_at : a), ready[0].run_at) : null;
  setText($('t-ready-sub'), oldest ? 'oldest waiting ' + fmtDur(serverNow() - Date.parse(oldest)) : 'queue is empty');
  const workers = data.nodes.filter((n) => n.kind === 'worker');
  const alive = workers.filter((n) => n.state === 'active' || n.state === 'draining');
  const slots = alive.reduce((a, n) => a + n.concurrency, 0);
  setText($('t-running-sub'), 'of ' + nf.format(slots) + ' slots');
  setText($('t-workers'), nf.format(alive.length));
  const lost = workers.filter((n) => n.state === 'lost').length;
  setText($('t-workers-sub'), lost ? lost + ' lost in the last minute' : 'none lost recently');
}

// ---------- nodes ----------

const nodeEls = new Map();

function heartbeatTone(ageMS, hbMS) {
  if (ageMS < 1.5 * hbMS) return 'ok';
  if (ageMS < 3 * hbMS) return 'warning';
  return 'critical';
}

function createNode() {
  const el = h('article', { class: 'node' });
  const name = h('span', { class: 'node-name' });
  const leaderBadge = h('span', { class: 'badge' });
  const stateBadge = h('span', { class: 'badge' });
  const meta = h('div', { class: 'node-meta' });
  const hbAge = h('span', { class: 'hb-age' });
  const meterFill = h('div');
  const meter = h('div', { class: 'meter ok', role: 'meter', 'aria-label': 'Silence before the node is marked lost' }, meterFill);
  const hb = h('div', { class: 'hb' }, h('span', { class: 'hb-label', text: 'Last heartbeat' }), hbAge, meter);
  const slotsHead = h('div', { class: 'slots-head' });
  const slots = h('ul', { class: 'slots' });
  const idle = h('div', { class: 'slots-idle', text: 'No running jobs' });
  const counts = h('span');
  const kill = h('button', { class: 'btn small kill', title: 'Send SIGKILL to this worker process' }, icon('bolt'), 'Kill');
  const freeze = h('button', { class: 'btn small freeze' }, icon('snow'), 'Freeze');
  const chaos = h('span', { class: 'chaos' }, kill, freeze);
  const foot = h('div', { class: 'node-foot' }, counts, chaos);
  el.append(h('div', { class: 'node-head' }, name, leaderBadge, stateBadge), meta, hb, slotsHead, slots, idle, foot);

  kill.addEventListener('click', () => {
    const n = el.node;
    act('Asked ' + n.id + ' to kill itself', 'POST', '/api/v1/nodes/' + encodeURIComponent(n.id) + '/chaos', { action: 'kill' });
  });
  freeze.addEventListener('click', () => {
    const n = el.node;
    act('Froze ' + n.id + ' for ' + freezeSeconds(n) + 's', 'POST', '/api/v1/nodes/' + encodeURIComponent(n.id) + '/chaos',
      { action: 'freeze', seconds: freezeSeconds(n) });
  });

  el.updateTimers = () => {
    const n = el.node;
    if (!n) return;
    const age = serverNow() - Date.parse(n.heartbeat_at);
    setText(hbAge, n.state === 'stopped' ? 'stopped ' + fmtDur(age) + ' ago' : fmtDur(age) + ' ago');
    const limit = 3 * n.heartbeat_ms;
    const frac = n.state === 'stopped' ? 0 : Math.min(1, age / limit);
    meterFill.style.width = (frac * 100).toFixed(1) + '%';
    meter.className = 'meter ' + heartbeatTone(age, n.heartbeat_ms);
    meter.setAttribute('aria-valuenow', String(Math.round(frac * 100)));
    meter.title = 'Marked lost after ' + fmtDur(limit) + ' without a heartbeat';
    for (const slot of slots.children) slot.updateTimers && slot.updateTimers(n);
  };

  el.update = (n, isLeader) => {
    el.node = n;
    const gone = n.state === 'lost' || n.state === 'stopped';
    el.classList.toggle('gone', gone);
    setText(name, n.id);
    name.title = n.name && n.name !== n.host ? n.name : '';
    if (isLeader) setBadge(leaderBadge, 'accent', 'star', 'Leader');
    else { leaderBadge.replaceChildren(); leaderBadge.dataset.sig = ''; }
    const [label, tone, ic] = NODE_STATES[n.state] || [n.state, 'neutral', 'neutral'];
    setBadge(stateBadge, tone, ic, label);
    const bits = [n.kind === 'server' ? 'API server' : 'worker', n.host, 'pid ' + n.pid];
    if (n.kind === 'worker') bits.push('queues ' + (n.queues || []).join(', '));
    if (n.elect) bits.push('leader candidate');
    setText(meta, bits.join(' · '));
    meta.title = meta.textContent;

    const isWorker = n.kind === 'worker';
    slotsHead.hidden = !isWorker;
    slots.hidden = !isWorker;
    idle.hidden = !isWorker || n.running.length > 0;
    if (isWorker) {
      slotsHead.replaceChildren(h('span', { text: 'Slots' }), h('span', { text: n.running.length + ' of ' + n.concurrency + ' busy' }));
      reconcile(slots, n.running, (j) => j.fence, createSlot, (slotEl, j) => slotEl.update(j, n));
    }
    setText(counts, isWorker ? nf.format(n.processed) + ' done · ' + nf.format(n.failed) + ' failed' : '');
    const showChaos = snap.chaos && n.chaos && n.state === 'active';
    chaos.hidden = !showChaos;
    freeze.lastChild.textContent = 'Freeze ' + freezeSeconds(n) + 's';
    freeze.title = 'Stop heartbeats and writes for ' + freezeSeconds(n) + 's: long enough for the lease to expire, so the worker returns as a zombie';
    el.updateTimers();
  };
  return el;
}

// A freeze outlasts the lease, so the frozen worker wakes up as a zombie.
function freezeSeconds(n) {
  return Math.max(5, Math.ceil((2 * (n.lease_ms || 3 * n.heartbeat_ms)) / 1000));
}

function createSlot() {
  const el = h('li', { class: 'slot' });
  const idBtn = h('button', { type: 'button' });
  const kind = h('span', { class: 'slot-kind' });
  const time = h('span', { class: 'slot-time' });
  const leaseText = h('span');
  const fill = h('div');
  const meter = h('div', { class: 'meter ok' }, fill);
  const lease = h('div', { class: 'slot-lease' }, meter, leaseText);
  el.append(idBtn, kind, time, lease);
  idBtn.addEventListener('click', () => openJob(el.job.id));

  el.updateTimers = (n) => {
    const j = el.job;
    const now = serverNow();
    setText(time, fmtDur(now - Date.parse(j.attempted_at)));
    const left = Date.parse(j.lease_expires_at) - now;
    const ttl = n.lease_ms || Math.max(left, 1);
    const frac = Math.max(0, Math.min(1, left / ttl));
    fill.style.width = (frac * 100).toFixed(1) + '%';
    const healthy = n.state === 'active' || n.state === 'draining';
    const atRisk = !healthy || frac < 0.34;
    meter.className = 'meter ' + (left <= 0 ? 'critical' : atRisk ? 'warning' : 'ok');
    el.classList.toggle('at-risk', !healthy);
    setText(leaseText, 'fence ' + j.fence + ' · ' + (left > 0 ? 'lease ' + fmtDur(left) : 'lease expired, awaiting rescue'));
  };
  el.update = (j, n) => {
    el.job = j;
    setText(idBtn, '#' + j.id);
    idBtn.setAttribute('aria-label', 'Open job ' + j.id);
    setText(kind, j.kind + ' · attempt ' + j.attempt + '/' + j.max_attempts);
    el.updateTimers(n);
  };
  return el;
}

function renderNodes(data) {
  const container = $('nodes');
  const leaderID = data.leader && data.leader.valid ? data.leader.node_id : null;
  const nodes = [...data.nodes].sort((a, b) =>
    (a.kind === b.kind ? 0 : a.kind === 'server' ? -1 : 1) || a.id.localeCompare(b.id, 'en', { numeric: true }));
  reconcile(container, nodes, (n) => n.id, (n) => {
    const el = createNode();
    nodeEls.set(n.id, el);
    return el;
  }, (el, n) => el.update(n, n.id === leaderID));
  for (const id of [...nodeEls.keys()]) if (!nodes.some((n) => n.id === id)) nodeEls.delete(id);
  $('nodes-empty').hidden = nodes.length > 0;
  const workers = nodes.filter((n) => n.kind === 'worker');
  const by = (st) => workers.filter((n) => n.state === st).length;
  const parts = [by('active') + ' workers active'];
  if (by('draining')) parts.push(by('draining') + ' draining');
  if (by('lost')) parts.push(by('lost') + ' lost');
  if (by('stopped')) parts.push(by('stopped') + ' stopped');
  parts.push('servers: ' + nodes.filter((n) => n.kind === 'server').length);
  setText($('nodes-sub'), parts.join(' · ') + '. Nodes that went quiet stay visible for a minute.');
}

// ---------- throughput chart ----------

const SERIES = [
  { key: 'succeeded', label: 'Succeeded', cls: 'fill-1' },
  { key: 'failed', label: 'Failed attempts', cls: 'fill-2' },
  { key: 'rescued', label: 'Rescued (lease expired)', cls: 'fill-3' },
];
const chartState = { hidden: new Set(), hover: -1, table: false };

function swatch(cls) {
  return s('svg', { class: 'swatch', viewBox: '0 0 10 10', 'aria-hidden': 'true' },
    s('rect', { class: cls, width: 10, height: 10, rx: 2 }));
}

function buildLegend() {
  $('tp-legend').replaceChildren(...SERIES.map((ser) => {
    const btn = h('button', { type: 'button', 'aria-pressed': 'true', title: 'Show or hide this series' },
      swatch(ser.cls), h('span', { text: ser.label }));
    btn.addEventListener('click', () => {
      if (chartState.hidden.has(ser.key)) chartState.hidden.delete(ser.key);
      else if (chartState.hidden.size < SERIES.length - 1) chartState.hidden.add(ser.key);
      btn.setAttribute('aria-pressed', String(!chartState.hidden.has(ser.key)));
      renderThroughput();
    });
    return h('li', null, btn);
  }));
}

function niceStep(max, count) {
  const raw = max / count;
  const mag = Math.pow(10, Math.floor(Math.log10(raw)));
  for (const m of [1, 2, 5, 10]) if (m * mag >= raw) return m * mag;
  return 10 * mag;
}

function roundedTop(x, y, w, hgt, r) {
  r = Math.min(r, w / 2, hgt);
  const b = y + hgt;
  return `M${x},${b}V${y + r}A${r},${r} 0 0 1 ${x + r},${y}H${x + w - r}A${r},${r} 0 0 1 ${x + w},${y + r}V${b}Z`;
}

function renderThroughput() {
  if (!snap) return;
  const buckets = snap.throughput;
  const visible = SERIES.filter((ser) => !chartState.hidden.has(ser.key));
  const totals = Object.fromEntries(SERIES.map((ser) => [ser.key, buckets.reduce((a, b) => a + b[ser.key], 0)]));
  setText($('tp-sub'), 'Last 5 minutes: ' + SERIES.map((ser) => nf.format(totals[ser.key]) + ' ' + ser.label.toLowerCase()).join(' · '));

  const fig = $('tp-chart');
  fig.hidden = chartState.table;
  $('tp-table').hidden = !chartState.table;
  if (chartState.table) { renderThroughputTable(buckets); return; }

  const W = Math.max(320, fig.clientWidth || 600);
  const H = 220;
  const m = { l: 40, r: 8, t: 10, b: 24 };
  const pw = W - m.l - m.r;
  const ph = H - m.t - m.b;
  const n = buckets.length;
  const band = pw / n;
  const bw = Math.max(2, Math.min(24, band * 0.7));
  const stackTotal = (b) => visible.reduce((a, ser) => a + b[ser.key], 0);
  const max = Math.max(...buckets.map(stackTotal), 0);
  const step = max > 0 ? niceStep(max, 4) : 1;
  const top = max > 0 ? Math.ceil(max / step) * step : 4;
  const y = (v) => m.t + ph - (v / top) * ph;

  const svg = s('svg', {
    viewBox: `0 0 ${W} ${H}`, width: W, height: H, tabindex: 0, role: 'group',
    'aria-roledescription': 'chart',
    'aria-label': 'Stacked columns of jobs finished per 5 seconds over the last 5 minutes. Use the arrow keys to read each column, or show the table.',
  });
  svg.append(s('defs', null,
    s('pattern', { id: 'tex-45', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(45)' },
      s('line', { x1: 0, y1: 0, x2: 0, y2: 6, stroke: 'CanvasText', 'stroke-width': 2 })),
    s('pattern', { id: 'tex-135', width: 6, height: 6, patternUnits: 'userSpaceOnUse', patternTransform: 'rotate(135)' },
      s('line', { x1: 0, y1: 0, x2: 0, y2: 6, stroke: 'CanvasText', 'stroke-width': 2 }))));

  if (chartState.hover >= 0 && chartState.hover < n) {
    svg.append(s('rect', { class: 'hover-band', x: m.l + chartState.hover * band, y: m.t, width: band, height: ph, rx: 3 }));
  }
  for (let v = 0; v <= top; v += step) {
    const yy = Math.round(y(v)) + 0.5;
    if (v > 0) svg.append(s('line', { class: 'grid', x1: m.l, x2: W - m.r, y1: yy, y2: yy }));
    svg.append(s('text', { class: 'tick', x: m.l - 8, y: yy + 4, 'text-anchor': 'end' }, nf.format(v)));
  }
  buckets.forEach((b, i) => {
    const x = m.l + i * band + (band - bw) / 2;
    let acc = 0;
    const segs = visible.filter((ser) => b[ser.key] > 0);
    segs.forEach((ser, k) => {
      const v = b[ser.key];
      let y0 = y(acc);
      let y1 = y(acc + v);
      acc += v;
      if (k > 0) y0 -= 1; // half of the 2px surface gap below
      if (k < segs.length - 1) y1 += 1; // and above
      const hgt = Math.max(1, y0 - y1);
      const isTop = k === segs.length - 1;
      svg.append(isTop
        ? s('path', { class: 'seg ' + ser.cls, d: roundedTop(x, y0 - hgt, bw, hgt, 4) })
        : s('rect', { class: 'seg ' + ser.cls, x, y: y0 - hgt, width: bw, height: hgt }));
    });
  });
  const base = Math.round(y(0)) + 0.5;
  svg.append(s('line', { class: 'baseline', x1: m.l, x2: W - m.r, y1: base, y2: base }));
  for (let i = n - 1; i >= 0; i -= 12) {
    const ago = (n - 1 - i) * 5;
    const label = ago === 0 ? 'now' : ago / 60 + 'm ago';
    svg.append(s('text', { class: 'tick', x: m.l + i * band + band / 2, y: H - 6, 'text-anchor': i === n - 1 ? 'end' : 'middle' }, label));
  }
  if (max === 0) {
    svg.append(s('text', { class: 'empty-msg', x: m.l + pw / 2, y: m.t + ph / 2, 'text-anchor': 'middle' }, 'No jobs finished in the last 5 minutes'));
  }
  // One hit area over the plot: the whole column band is the target.
  const hit = s('rect', { class: 'hit', x: m.l, y: m.t, width: pw, height: ph });
  svg.append(hit);
  const hadFocus = document.activeElement && fig.contains(document.activeElement);
  fig.replaceChildren(svg);
  if (hadFocus) svg.focus({ preventScroll: true });
  chartState.geom = { W, m, band, n, svg };
  showChartTooltip();
}

// Pointer and keyboard handlers live on the figure, which is never replaced.
function wireChart() {
  const fig = $('tp-chart');
  fig.addEventListener('pointermove', (e) => {
    const g = chartState.geom;
    if (!g || !g.svg.isConnected) return;
    const r = g.svg.getBoundingClientRect();
    const px = ((e.clientX - r.left) / r.width) * g.W;
    const i = Math.floor((px - g.m.l) / g.band);
    setHover(i >= 0 && i < g.n ? i : -1);
  });
  fig.addEventListener('pointerleave', () => setHover(-1));
  fig.addEventListener('keydown', (e) => {
    const g = chartState.geom;
    if (!g || !snap) return;
    if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
      e.preventDefault();
      const cur = chartState.hover < 0 ? g.n - 1 : chartState.hover + (e.key === 'ArrowLeft' ? -1 : 1);
      setHover(Math.max(0, Math.min(g.n - 1, cur)));
      const b = snap.throughput[chartState.hover];
      setText($('tp-live'), fmtClock(b.at) + ': ' + SERIES.map((ser) => b[ser.key] + ' ' + ser.label.toLowerCase()).join(', '));
    } else if (e.key === 'Escape') setHover(-1);
  });
  fig.addEventListener('focusin', () => { if (chartState.hover < 0 && chartState.geom) setHover(chartState.geom.n - 1); });
  fig.addEventListener('focusout', (e) => { if (e.relatedTarget && !fig.contains(e.relatedTarget)) setHover(-1); });
}

function setHover(i) {
  if (chartState.hover === i) return;
  chartState.hover = i;
  renderThroughput();
}

function showChartTooltip() {
  const tip = $('tooltip');
  const i = chartState.hover;
  if (i < 0 || !snap || !chartState.geom) { tip.hidden = true; return; }
  const b = snap.throughput[i];
  if (!b) { tip.hidden = true; return; }
  const { W, m, band, svg } = chartState.geom;
  const rows = SERIES.filter((ser) => !chartState.hidden.has(ser.key)).reverse().map((ser) => {
    const key = h('span', { class: 'key-line ' + ser.cls });
    return h('div', { class: 'tt-row' }, key, h('strong', { text: nf.format(b[ser.key]) }), h('span', { text: ser.label }));
  });
  const total = SERIES.filter((ser) => !chartState.hidden.has(ser.key)).reduce((a, ser) => a + b[ser.key], 0);
  const end = new Date(Date.parse(b.at) + 5000);
  tip.replaceChildren(
    h('div', { class: 'tt-title', text: fmtClock(b.at) + '–' + fmtClock(end) }),
    ...rows,
    h('div', { class: 'tt-row tt-total' }, h('span'), h('strong', { text: nf.format(total) }), h('span', { text: 'Total' })));
  tip.hidden = false;
  const r = svg.getBoundingClientRect();
  const scale = r.width / W;
  const cx = r.left + (m.l + i * band + band / 2) * scale;
  const tw = tip.offsetWidth;
  let left = cx + 14;
  if (left + tw > window.innerWidth - 8) left = cx - 14 - tw;
  tip.style.left = Math.max(8, left) + 'px';
  tip.style.top = Math.max(8, r.top + 8) + 'px';
}

function renderThroughputTable(buckets) {
  const rows = buckets.filter((b) => SERIES.some((ser) => b[ser.key] > 0)).reverse();
  const table = h('table', { class: 'data' },
    h('caption', { class: 'sr-only', text: 'Jobs finished per 5-second window, newest first' }),
    h('thead', null, h('tr', null, h('th', { text: 'Window' }),
      ...SERIES.map((ser) => h('th', { class: 'num', text: ser.label })), h('th', { class: 'num', text: 'Total' }))),
    h('tbody', null, rows.map((b) => h('tr', null,
      h('td', { class: 'when', text: fmtClock(b.at) + '–' + fmtClock(Date.parse(b.at) + 5000) }),
      ...SERIES.map((ser) => h('td', { class: 'num', text: nf.format(b[ser.key]) })),
      h('td', { class: 'num', text: nf.format(SERIES.reduce((a, ser) => a + b[ser.key], 0)) })))));
  const note = h('p', { class: 'note', text: rows.length ? 'Windows with no finished jobs are left out.' : 'No jobs finished in the last 5 minutes.' });
  $('tp-table').replaceChildren(table, note);
}

// ---------- jobs ----------

const TABS = [
  { key: 'running', label: 'Running', stat: 'running', when: 'Running for', detail: 'Worker · fence · lease' },
  { key: 'ready', label: 'Ready', stat: 'ready', when: 'Waiting for', detail: 'Priority' },
  { key: 'waiting', label: 'Scheduled', stat: 'waiting', when: 'Runs', detail: 'Arguments' },
  { key: 'retrying', label: 'Retrying', stat: 'retrying', when: 'Next attempt', detail: 'Last error' },
  { key: 'dead', label: 'Dead letters', stat: 'dead', when: 'Gave up', detail: 'Last error' },
  { key: 'succeeded', label: 'Succeeded', stat: 'succeeded', when: 'Finished', detail: 'Result' },
  { key: 'cancelled', label: 'Cancelled', stat: 'cancelled', when: 'Cancelled', detail: 'Arguments' },
];
let jobTab = 'running';

function buildTabs() {
  $('job-tabs').replaceChildren(...TABS.map((t) => {
    const btn = h('button', { class: 'tab', role: 'tab', id: 'tab-' + t.key, 'aria-selected': String(t.key === jobTab), 'aria-controls': 'jobs-table' },
      h('span', { text: t.label }), h('span', { class: 'count', text: '' }));
    btn.addEventListener('click', () => { jobTab = t.key; renderJobs(); });
    btn.addEventListener('keydown', (e) => {
      if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
      const i = TABS.findIndex((x) => x.key === jobTab);
      jobTab = TABS[(i + (e.key === 'ArrowRight' ? 1 : TABS.length - 1)) % TABS.length].key;
      renderJobs();
      $('tab-' + jobTab).focus();
    });
    return btn;
  }));
}

const short = (raw, max = 80) => {
  if (raw == null) return '';
  const text = typeof raw === 'string' ? raw : JSON.stringify(raw);
  return text.length > max ? text.slice(0, max - 1) + '…' : text;
};

function createJobRow() {
  const tr = h('tr', { class: 'clickable' });
  const idBtn = h('button', { class: 'id-btn', type: 'button' });
  tr.cells_ = [h('td', { class: 'num' }, idBtn), h('td'), h('td'), h('td', { class: 'num' }), h('td', { class: 'when' }), h('td', { class: 'detail' })];
  tr.append(...tr.cells_);
  tr.addEventListener('click', () => openJob(tr.job.id));
  return tr;
}

function updateJobRow(tr, j) {
  tr.job = j;
  const [idCell, kind, queue, attempt, when, detail] = tr.cells_;
  setText(idCell.firstChild, '#' + j.id);
  setText(kind, j.kind);
  setText(queue, j.queue);
  setText(attempt, j.attempt + ' / ' + j.max_attempts);
  const whenSpan = h('span');
  let detailText = '';
  switch (jobTab) {
    case 'running':
      live(whenSpan, 'since', j.attempted_at);
      detailText = (j.worker_id || '') + ' · fence ' + j.fence + ' · lease ' + relative(j.lease_expires_at).replace(/^in /, '');
      break;
    case 'ready': live(whenSpan, 'since', j.run_at); detailText = 'priority ' + j.priority; break;
    case 'waiting': live(whenSpan, 'rel', j.run_at); detailText = short(j.args); break;
    case 'retrying': live(whenSpan, 'rel', j.run_at); detailText = short(j.last_error); break;
    case 'dead': live(whenSpan, 'rel', j.finished_at); detailText = short(j.last_error); break;
    case 'succeeded': live(whenSpan, 'rel', j.finished_at); detailText = short(j.result) || '—'; break;
    default: live(whenSpan, 'rel', j.finished_at); detailText = short(j.args);
  }
  when.replaceChildren(whenSpan);
  setText(detail, detailText);
  detail.title = detailText;
}

function renderJobs() {
  if (!snap) return;
  const tab = TABS.find((t) => t.key === jobTab);
  for (const t of TABS) {
    const btn = $('tab-' + t.key);
    btn.setAttribute('aria-selected', String(t.key === jobTab));
    btn.tabIndex = t.key === jobTab ? 0 : -1;
    setText(btn.lastChild, fmtCount(snap.stats[t.stat] || 0));
  }
  setText($('jobs-when'), tab.when);
  setText($('jobs-detail'), tab.detail);
  const jobs = snap.jobs[tab.key] || [];
  reconcile($('jobs-body'), jobs, (j) => j.id, createJobRow, updateJobRow);
  $('jobs-empty').hidden = jobs.length > 0;
  const total = snap.stats[tab.stat] || 0;
  setText($('jobs-sub'), total > jobs.length
    ? 'Showing ' + jobs.length + ' of ' + nf.format(total) + '. Select a job for its full history.'
    : 'Select a job for its full history.');
}

// ---------- schedules ----------

function createScheduleRow() {
  const tr = h('tr');
  const btn = h('button', { class: 'btn small', type: 'button' });
  tr.cells_ = [h('td', { class: 'mono' }), h('td', { class: 'mono' }), h('td'), h('td', { class: 'when' }), h('td', { class: 'when' }), h('td'), h('td', null, btn)];
  tr.append(...tr.cells_);
  btn.addEventListener('click', () => {
    const sc = tr.schedule;
    const verb = sc.enabled ? 'pause' : 'resume';
    act((sc.enabled ? 'Paused ' : 'Resumed ') + sc.name, 'POST', '/api/v1/schedules/' + encodeURIComponent(sc.name) + '/' + verb);
  });
  return tr;
}

function updateScheduleRow(tr, sc) {
  tr.schedule = sc;
  const [name, spec, kind, next, last, state, action] = tr.cells_;
  setText(name, sc.name);
  setText(spec, sc.spec + (sc.timezone && sc.timezone !== 'UTC' ? ' (' + sc.timezone + ')' : ''));
  setText(kind, sc.kind);
  next.replaceChildren(sc.enabled ? live(h('span'), 'rel', sc.next_run_at) : h('span', { text: '—' }));
  last.replaceChildren(sc.last_run_at ? live(h('span'), 'rel', sc.last_run_at) : h('span', { text: 'never' }));
  if (!state.firstChild) state.append(h('span', { class: 'badge' }));
  setBadge(state.firstChild, sc.enabled ? 'good' : 'neutral', sc.enabled ? 'good' : 'pause', sc.enabled ? 'Active' : 'Paused');
  setText(action.firstChild, sc.enabled ? 'Pause' : 'Resume');
}

function renderSchedules(data) {
  const list = data.schedules || [];
  reconcile($('sched-body'), list, (sc) => sc.id, createScheduleRow, updateScheduleRow);
  $('sched-empty').hidden = list.length > 0;
}

// ---------- events ----------

let feedMode = 'notable';
let newestSeen = 0;

function createEvent(ev) {
  const li = h('li', { class: 'ev' });
  const [label, tone, ic] = eventKind(ev.kind);
  const meta = h('div', { class: 'ev-meta' });
  if (ev.job_id) {
    const b = h('button', { type: 'button', text: 'job #' + ev.job_id });
    b.addEventListener('click', () => openJob(ev.job_id));
    meta.append(b);
  }
  if (ev.node_id) meta.append(h('span', { class: 'mono', text: ev.node_id }));
  if (ev.fence) meta.append(h('span', { text: 'fence ' + ev.fence }));
  li.append(
    h('div', { class: 'ev-top' }, h('span', { class: 'ev-kind tone-' + tone }, icon(ic), h('span', { text: label })),
      h('time', { class: 'ev-time', datetime: ev.at, text: fmtClock(ev.at, true) })),
    h('p', { class: 'ev-msg', text: ev.message }));
  if (meta.childNodes.length) li.append(meta);
  if (newestSeen && ev.id > newestSeen) li.classList.add('fresh');
  return li;
}

function renderEvents() {
  if (!snap) return;
  const list = (feedMode === 'notable' ? snap.notable : snap.events) || [];
  reconcile($('events'), list, (ev) => ev.id, createEvent, () => {});
  $('events-empty').hidden = list.length > 0;
  for (const ev of [...(snap.events || []), ...(snap.notable || [])]) newestSeen = Math.max(newestSeen, ev.id);
}

function setFeedMode(mode) {
  feedMode = mode;
  $('feed-notable').setAttribute('aria-pressed', String(mode === 'notable'));
  $('feed-all').setAttribute('aria-pressed', String(mode === 'all'));
  renderEvents();
}

// ---------- job drawer ----------

let drawerJob = null;
let drawerFetched = 0;
let drawerLoading = false;

async function openJob(id) {
  drawerJob = { id, job: null, events: [] };
  $('drawer').hidden = false;
  setText($('drawer-title'), 'Job #' + id);
  $('drawer-body').replaceChildren(h('p', { class: 'sub', text: 'Loading…' }));
  await loadDrawer(true);
  $('drawer-close').focus();
}

function closeDrawer() {
  drawerJob = null;
  $('drawer').hidden = true;
}

async function loadDrawer() {
  if (!drawerJob || drawerLoading) return;
  drawerLoading = true;
  const id = drawerJob.id;
  try {
    const data = await api('GET', '/api/v1/jobs/' + id);
    if (drawerJob && drawerJob.id === id) {
      drawerJob.job = data.job;
      drawerJob.events = data.events || [];
      drawerFetched = Date.now();
      renderDrawer();
    }
  } catch (err) {
    if (drawerJob && drawerJob.id === id) $('drawer-body').replaceChildren(h('p', { class: 'sub', text: 'Could not load the job: ' + err.message }));
  } finally {
    drawerLoading = false;
  }
}

function refreshDrawer() {
  if (!drawerJob || !drawerJob.job) return;
  const finished = ['succeeded', 'dead', 'cancelled'].includes(drawerJob.job.state);
  if (Date.now() - drawerFetched > (finished ? 5000 : 1000)) loadDrawer();
}

function kv(pairs) {
  const dl = h('dl', { class: 'kv' });
  for (const [k, v] of pairs) if (v != null && v !== '') dl.append(h('dt', { text: k }), h('dd', null, v));
  return dl;
}

const when = (t) => (t ? fmtClock(t, true) + ' (' + relative(t) + ')' : null);
const pretty = (raw) => { try { return JSON.stringify(raw, null, 2); } catch { return String(raw); } };

function renderDrawer() {
  const { job: j, events } = drawerJob;
  const [label, tone, ic] = JOB_STATES[j.state] || [j.state, 'neutral', 'neutral'];
  setBadge($('drawer-state'), tone, ic, label);
  const body = [
    kv([
      ['Kind', j.kind],
      ['Queue', j.queue],
      ['Attempt', j.attempt + ' of ' + j.max_attempts],
      ['Priority', String(j.priority)],
      ['Run at', when(j.run_at)],
      ['Created', when(j.created_at)],
      ['Worker', j.worker_id],
      ['Fence', j.fence != null ? String(j.fence) : null],
      ['Lease expires', j.lease_expires_at ? when(j.lease_expires_at) : null],
      ['Finished', when(j.finished_at)],
      ['Timeout', j.timeout_seconds ? j.timeout_seconds + 's' : null],
      ['Idempotency key', j.idempotency_key],
      ['Schedule', j.schedule_id != null ? '#' + j.schedule_id : null],
    ]),
  ];
  if (j.last_error) body.push(h('section', null, h('h3', { text: 'Last error' }), h('pre', { class: 'code', text: j.last_error })));
  body.push(h('section', null, h('h3', { text: 'Arguments' }), h('pre', { class: 'code', text: pretty(j.args) })));
  if (j.result != null) body.push(h('section', null, h('h3', { text: 'Result' }), h('pre', { class: 'code', text: pretty(j.result) })));
  const tl = h('ol', { class: 'timeline' }, events.map((ev) => {
    const [evLabel, evTone, evIc] = eventKind(ev.kind);
    return h('li', null,
      h('div', { class: 'ev-top' }, h('span', { class: 'ev-kind tone-' + evTone }, icon(evIc), h('span', { text: evLabel })),
        h('time', { class: 'ev-time', datetime: ev.at, text: fmtClock(ev.at, true) })),
      h('p', { class: 'ev-msg', text: ev.message }));
  }));
  body.push(h('section', null, h('h3', { text: 'History' }), events.length ? tl : h('p', { class: 'sub', text: 'No events.' })));
  $('drawer-body').replaceChildren(...body);

  $('job-retry').disabled = !['dead', 'cancelled', 'retryable', 'scheduled', 'available'].includes(j.state);
  $('job-cancel').disabled = !['scheduled', 'available', 'retryable'].includes(j.state);
  $('job-delete').disabled = !['succeeded', 'dead', 'cancelled'].includes(j.state);
}

async function jobAction(verb) {
  if (!drawerJob) return;
  const id = drawerJob.id;
  const labels = { retry: 'Requeued job #' + id, cancel: 'Cancelled job #' + id, delete: 'Deleted job #' + id };
  const out = verb === 'delete'
    ? await act(labels[verb], 'DELETE', '/api/v1/jobs/' + id)
    : await act(labels[verb], 'POST', '/api/v1/jobs/' + id + '/' + verb);
  if (verb === 'delete' && out !== null) closeDrawer();
  else loadDrawer();
}

// ---------- theme ----------

const THEMES = ['auto', 'light', 'dark'];
function applyTheme(theme) {
  if (theme === 'auto') document.documentElement.removeAttribute('data-theme');
  else document.documentElement.setAttribute('data-theme', theme);
  setText($('theme-btn'), 'Theme: ' + theme);
}

// ---------- wiring ----------

function init() {
  buildLegend();
  buildTabs();
  wireChart();
  let theme = localStorage.getItem('baton-theme') || 'auto';
  if (!THEMES.includes(theme)) theme = 'auto';
  applyTheme(theme);
  $('theme-btn').addEventListener('click', () => {
    theme = THEMES[(THEMES.indexOf(theme) + 1) % THEMES.length];
    localStorage.setItem('baton-theme', theme);
    applyTheme(theme);
    renderThroughput();
  });
  $('tp-toggle').addEventListener('click', () => {
    chartState.table = !chartState.table;
    $('tp-toggle').setAttribute('aria-pressed', String(chartState.table));
    setText($('tp-toggle'), chartState.table ? 'Show chart' : 'Show table');
    $('tp-legend').hidden = chartState.table;
    chartState.hover = -1;
    $('tooltip').hidden = true;
    renderThroughput();
  });
  $('feed-notable').addEventListener('click', () => setFeedMode('notable'));
  $('feed-all').addEventListener('click', () => setFeedMode('all'));
  $('enqueue-demo').addEventListener('click', () => act('Enqueued 50 transfers', 'POST', '/api/v1/demo/transfers', { count: 50 }));
  $('token-btn').addEventListener('click', openTokenDialog);
  $('token-cancel').addEventListener('click', () => { pendingAfterToken = null; $('token-dialog').close(); });
  $('token-form').addEventListener('submit', (e) => {
    e.preventDefault();
    const value = $('token-input').value.trim();
    if (!value) return;
    sessionStorage.setItem(tokenKey, value);
    $('token-dialog').close();
    const again = pendingAfterToken;
    pendingAfterToken = null;
    if (again) again();
  });
  $('drawer-close').addEventListener('click', closeDrawer);
  $('job-retry').addEventListener('click', () => jobAction('retry'));
  $('job-cancel').addEventListener('click', () => jobAction('cancel'));
  $('job-delete').addEventListener('click', () => jobAction('delete'));
  document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape' && !$('drawer').hidden && !$('token-dialog').open) closeDrawer();
  });
  new ResizeObserver(() => renderThroughput()).observe($('tp-chart'));
  window.addEventListener('scroll', () => { if (chartState.hover >= 0) showChartTooltip(); }, { passive: true });
  setInterval(tick, 250);
  setConn('connecting');
  connect();
}

init();
