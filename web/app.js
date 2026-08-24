const API = '/api/v1';

async function api(path, opts = {}) {
  const res = await fetch(API + path, {
    headers: { 'Content-Type': 'application/json' },
    ...opts,
  });
  const text = await res.text();
  let data;
  try { data = JSON.parse(text); } catch { data = { message: text }; }
  return { ok: res.ok, status: res.status, data };
}

function setResult(id, ok, text) {
  const el = document.getElementById(id);
  el.textContent = text;
  el.className = 'result ' + (ok ? 'ok' : 'err');
}

// Tabs
document.querySelectorAll('nav button').forEach(btn => {
  btn.addEventListener('click', () => {
    document.querySelectorAll('nav button').forEach(b => b.classList.remove('active'));
    document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById('tab-' + btn.dataset.tab).classList.add('active');
  });
});

// Health
async function checkHealth() {
  const r = await fetch('/healthz');
  const badge = document.getElementById('health-badge');
  if (r.ok) {
    badge.textContent = '已连接';
    badge.className = 'badge ok';
  } else {
    badge.textContent = '离线';
    badge.className = 'badge bad';
  }
}
checkHealth();
setInterval(checkHealth, 10000);

// Events
document.getElementById('event-form').addEventListener('submit', async e => {
  e.preventDefault();
  const form = new FormData(e.target);
  let labels;
  try { labels = JSON.parse(form.get('labels') || '{}'); } catch { labels = {}; }
  const body = {
    event_id: form.get('event_id'),
    source_gateway_id: form.get('source_gateway_id'),
    device_id: form.get('device_id'),
    device_type: form.get('device_type'),
    metric: form.get('metric'),
    value: parseFloat(form.get('value')),
    unit: form.get('unit') || '',
    labels,
  };
  const r = await api('/events', { method: 'POST', body: JSON.stringify(body) });
  setResult('event-result', r.ok, JSON.stringify(r.data, null, 2));
  if (r.ok) loadEvents();
});

async function loadEvents() {
  const dev = document.getElementById('event-filter-device').value;
  const r = await api('/events' + (dev ? '?device_id=' + encodeURIComponent(dev) : ''));
  const tbody = document.querySelector('#event-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(ev => {
    tbody.innerHTML += `<tr>
      <td>${ev.id}</td><td class="mono">${ev.event_id}</td><td>${ev.device_id}</td>
      <td>${ev.metric}</td><td>${ev.value}${ev.unit}</td><td>${ev.status}</td></tr>`;
  });
}
document.getElementById('event-refresh').addEventListener('click', loadEvents);

// Rules
document.getElementById('rule-form').addEventListener('submit', async e => {
  e.preventDefault();
  const form = new FormData(e.target);
  let match, actions;
  try { match = JSON.parse(form.get('match')); } catch { match = {}; }
  try { actions = JSON.parse(form.get('actions')); } catch { actions = []; }
  const body = {
    name: form.get('name'),
    priority: parseInt(form.get('priority'), 10),
    routing_mode: form.get('routing_mode'),
    match,
    actions,
  };
  const r = await api('/rules', { method: 'POST', body: JSON.stringify(body) });
  setResult('rule-result', r.ok, JSON.stringify(r.data, null, 2));
  if (r.ok) loadRules();
});

async function loadRules() {
  const r = await api('/rules');
  const tbody = document.querySelector('#rule-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(rule => {
    tbody.innerHTML += `<tr>
      <td>${rule.id}</td><td>${rule.name}</td><td>${rule.priority}</td>
      <td>${rule.routing_mode}</td><td>${rule.version}</td><td>${rule.enabled ? rule.status : 'disabled'}</td>
      <td><button onclick="disableRule(${rule.id})">禁用</button></td></tr>`;
  });
}
document.getElementById('rule-refresh').addEventListener('click', loadRules);

window.disableRule = async id => {
  const r = await api('/rules/' + id + '/disable', { method: 'POST' });
  setResult('rule-result', r.ok, JSON.stringify(r.data, null, 2));
  loadRules();
};

document.getElementById('history-load').addEventListener('click', async () => {
  const id = document.getElementById('history-rule-id').value;
  const r = await api('/rules/' + id + '/history');
  const tbody = document.querySelector('#history-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(h => {
    tbody.innerHTML += `<tr><td>${h.version}</td><td>${h.change_reason}</td><td>${h.created_at}</td></tr>`;
  });
});

// Traces
async function loadTraces() {
  const ev = document.getElementById('trace-filter-event').value;
  const r = await api('/traces' + (ev ? '?event_id=' + encodeURIComponent(ev) : ''));
  const tbody = document.querySelector('#trace-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(t => {
    tbody.innerHTML += `<tr>
      <td>${t.id}</td><td class="mono">${t.event_id}</td><td>${t.rule_id}</td>
      <td>${t.action_type}</td><td>${t.action_status}</td><td>${t.attempt}</td><td>${t.duration_ms}</td></tr>`;
  });
}
document.getElementById('trace-refresh').addEventListener('click', loadTraces);

// Dead letters
async function loadDeadLetters() {
  const r = await api('/dead-letters');
  const tbody = document.querySelector('#dl-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(d => {
    tbody.innerHTML += `<tr>
      <td>${d.id}</td><td class="mono">${d.event_id}</td><td>${d.rule_id}</td>
      <td>${d.action_type}</td><td>${d.status}</td><td>${d.failure_reason}</td>
      <td>${d.status === 'open' ? `<button onclick="replay(${d.id})">重放</button>` : ''}</td></tr>`;
  });
}
document.getElementById('dl-refresh').addEventListener('click', loadDeadLetters);

window.replay = async id => {
  const r = await api('/dead-letters/' + id + '/replay', { method: 'POST' });
  setResult('event-result', r.ok, JSON.stringify(r.data, null, 2));
  loadDeadLetters();
};

// Alerts
async function loadAlerts() {
  const r = await api('/alerts');
  const tbody = document.querySelector('#alert-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(a => {
    tbody.innerHTML += `<tr>
      <td>${a.id}</td><td class="mono">${a.event_id}</td><td>${a.device_id}</td>
      <td>${a.metric}</td><td>${a.value}${a.unit || ''}</td><td>${a.target}</td><td>${a.created_at}</td></tr>`;
  });
}
document.getElementById('alert-refresh').addEventListener('click', loadAlerts);

// Archives
async function loadArchives() {
  const ev = document.getElementById('archive-filter-event').value;
  const r = await api('/archives' + (ev ? '?event_id=' + encodeURIComponent(ev) : ''));
  const tbody = document.querySelector('#archive-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(a => {
    tbody.innerHTML += `<tr>
      <td>${a.id}</td><td class="mono">${a.event_id}</td><td>${a.target}</td>
      <td>${a.created_at}</td><td class="mono">${JSON.stringify(a.payload).slice(0, 80)}</td></tr>`;
  });
}
document.getElementById('archive-refresh').addEventListener('click', loadArchives);

// Audit
async function loadAudit() {
  const et = document.getElementById('audit-filter-type').value;
  const r = await api('/audit' + (et ? '?entity_type=' + encodeURIComponent(et) : ''));
  const tbody = document.querySelector('#audit-table tbody');
  tbody.innerHTML = '';
  (r.data || []).forEach(a => {
    tbody.innerHTML += `<tr>
      <td>${a.id}</td><td>${a.event_type}</td><td>${a.entity_type}</td>
      <td class="mono">${a.entity_id}</td><td>${a.actor}</td><td>${a.created_at}</td></tr>`;
  });
}
document.getElementById('audit-refresh').addEventListener('click', loadAudit);

// Initial loads
loadEvents();
loadRules();
loadTraces();
loadDeadLetters();
loadAlerts();
loadArchives();
loadAudit();
