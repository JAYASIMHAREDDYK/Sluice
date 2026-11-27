const $ = (id) => document.getElementById(id);
const navigation = [...document.querySelectorAll('[data-view]')];
const recordButtons = [...document.querySelectorAll('[data-record]')];
const actionButtons = [...document.querySelectorAll('[data-action]')];
const numberFormat = new Intl.NumberFormat();
const timeFormat = new Intl.DateTimeFormat(undefined, { timeStyle: 'medium' });
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium' });
const samples = [];

let view = 'overview';
let recordType = 'transactions';
let filters = new URLSearchParams({ limit: '50' });
let ledgerRequest;
let dashboardRequest;
let lastRequest;
let lastRequestAccepted = false;
let sending = false;

function formatNumber(value) {
  if (typeof value === 'string' && /^-?\d+$/.test(value)) return numberFormat.format(BigInt(value));
  if (typeof value === 'number' && Number.isFinite(value)) return numberFormat.format(value);
  return '—';
}

async function fetchJson(url, { signal, allowUnavailable = false } = {}) {
  const timeout = window.AbortSignal.timeout(8000);
  const response = await fetch(url, {
    cache: 'no-store',
    signal: signal ? window.AbortSignal.any([signal, timeout]) : timeout
  });
  if (!response.ok && !(allowUnavailable && response.status === 503)) {
    throw new Error('HTTP ' + response.status);
  }
  return response.json();
}

function showView() {
  const hash = window.location.hash.slice(1);
  const active = navigation.find(link => link.dataset.view === hash) || navigation[0];
  view = active.dataset.view;
  for (const link of navigation) {
    const selected = link === active;
    $(link.dataset.view + 'View').hidden = !selected;
    if (selected) link.setAttribute('aria-current', 'page');
    else link.removeAttribute('aria-current');
  }
  const pageName = active.textContent.trim();
  $('breadcrumb').querySelector('strong').textContent = pageName;
  document.title = pageName + ' · Sluice';
  if (view === 'ledger') loadLedger();
  else ledgerRequest?.abort();
  if (view === 'overview') {
    drawChart();
    if (dashboardRequest) dashboardRequest.then(() => { if (view === 'overview') refreshDashboard(); });
    else refreshDashboard();
  }
}

function renderHealth(health) {
  const labels = { ok: 'online', degraded: 'partially available', unhealthy: 'unavailable' };
  const tones = { ok: 'good', degraded: 'warn', unhealthy: 'bad' };
  const status = health?.status;
  $('gatewayStatus').textContent = 'Gateway ' + (labels[status] || 'unreachable');
  $('gatewayDot').dataset.tone = tones[status] || 'bad';
  for (const field of $('healthList').querySelectorAll('[data-component]')) {
    const result = health?.components?.[field.dataset.component];
    if (result === 'ok') {
      field.textContent = 'Available';
      field.dataset.tone = 'good';
    } else if (result?.startsWith('error:')) {
      field.textContent = 'Unavailable';
      field.dataset.tone = 'bad';
    } else {
      field.textContent = result === 'unconfigured' ? 'Not configured' : 'Unknown';
      field.dataset.tone = '';
    }
    field.title = result || '';
  }
}

function renderMetrics(metrics) {
  const postgres = metrics?.postgres?.error ? null : metrics?.postgres;
  const kafka = metrics?.kafka?.error ? null : metrics?.kafka;
  $('transactionsCount').textContent = formatNumber(postgres?.transactionsCount);
  $('totalVolume').textContent = formatNumber(postgres?.totalVolume);
  $('consumerLag').textContent = formatNumber(kafka?.consumerLag);
  $('dlqMessages').textContent = formatNumber(kafka?.dlqMessages);
  $('idempotencyCount').textContent = postgres
    ? formatNumber(postgres.idempotencyKeysCount) + (postgres.idempotencyKeysCount === 1 ? ' unique request' : ' unique requests')
    : 'Saved to the ledger';
  $('accountCount').textContent = postgres
    ? formatNumber(postgres.accountsCount) + (postgres.accountsCount === 1 ? ' account' : ' accounts')
    : 'Sum of saved transactions';
  $('dlqTopic').textContent = 'Cumulative position in the failed queue';
  $('lagTopic').textContent = 'How far the worker is behind over time';

  const missing = [];
  if (!postgres) missing.push('PostgreSQL');
  if (!kafka) missing.push('Kafka');
  $('metricsNotice').hidden = missing.length === 0;
  $('metricsNotice').textContent = 'Metrics unavailable for ' + missing.join(' and ') + '.';

  const lag = kafka?.consumerLag;
  samples.push({ time: Date.now(), value: Number.isSafeInteger(lag) && lag >= 0 ? lag : null });
  if (samples.length > 40) samples.shift();
  drawChart();
}

function drawChart() {
  if (view !== 'overview') return;
  const canvas = $('lagChart');
  const { width, height } = canvas.getBoundingClientRect();
  if (!width || !height) return;

  const scale = window.devicePixelRatio || 1;
  canvas.width = Math.round(width * scale);
  canvas.height = Math.round(height * scale);
  const context = canvas.getContext('2d');
  context.scale(scale, scale);

  const valid = samples.filter(sample => sample.value !== null);
  const latest = samples.at(-1);
  const axis = $('chartAxis');
  const times = $('chartTimes');
  axis.replaceChildren();
  times.replaceChildren();
  $('sampleCount').textContent = valid.length ? valid.length + (valid.length === 1 ? ' reading' : ' readings') : 'This session';
  $('chartHint').hidden = valid.length > 0;
  $('chartHint').textContent = latest ? 'Queue backlog is unavailable.' : 'Waiting for queue data…';
  if (!valid.length) {
    canvas.setAttribute('aria-label', 'No queue backlog readings available');
    return;
  }

  const ceiling = Math.max(3, Math.ceil(Math.max(...valid.map(s => s.value)) / 3) * 3);
  for (const fraction of [1, 2 / 3, 1 / 3, 0]) {
    const label = document.createElement('span');
    label.textContent = formatNumber(Math.round(ceiling * fraction));
    axis.append(label);
  }
  for (const sample of samples.length > 1 ? [samples[0], latest] : [latest]) {
    const label = document.createElement('span');
    label.textContent = timeFormat.format(sample.time);
    times.append(label);
  }

  const start = samples[0].time;
  const duration = latest.time - start;
  const points = samples.map(sample => {
    if (sample.value === null) return null;
    return {
      x: duration > 0 ? 5 + (width - 10) * (sample.time - start) / duration : width / 2,
      y: height - 5 - (height - 10) * sample.value / ceiling
    };
  });
  context.strokeStyle = '#145388';
  context.fillStyle = '#145388';
  context.lineWidth = 2;
  context.beginPath();
  let previous = false;
  for (const point of points) {
    if (point && previous) context.lineTo(point.x, point.y);
    else if (point) context.moveTo(point.x, point.y);
    previous = Boolean(point);
  }
  context.stroke();
  for (const point of points) {
    if (!point) continue;
    context.beginPath();
    context.arc(point.x, point.y, 2.7, 0, Math.PI * 2);
    context.fill();
  }
  canvas.setAttribute('aria-label', latest.value === null
    ? 'Queue backlog history. Latest reading unavailable.'
    : 'Queue backlog history. Latest reading: ' + formatNumber(latest.value) + (latest.value === 1 ? ' position behind.' : ' positions behind.'));
}

function tableMessage(body, columns, message) {
  const row = document.createElement('tr');
  const cell = document.createElement('td');
  cell.colSpan = columns;
  cell.className = 'table-message';
  cell.textContent = message;
  row.append(cell);
  body.replaceChildren(row);
}

function renderRows(body, rows, type) {
  if (!Array.isArray(rows)) throw new Error('Invalid ledger response');
  const columns = type === 'accounts' ? 3 : type === 'recent' ? 5 : 6;
  if (!rows.length) {
    tableMessage(body, columns, type === 'accounts' ? 'No matching accounts.' : 'No saved transactions match your filters.');
    return;
  }

  const fragment = document.createDocumentFragment();
  for (const item of rows) {
    const row = document.createElement('tr');
    const cells = [];
    if (type !== 'accounts') {
      const time = new Date(item.created_at).getTime();
      cells.push([Number.isFinite(time) ? dateFormat.format(time) : '—']);
    }
    cells.push([item.tenant_id], [item.account_id]);
    if (type !== 'accounts') cells.push([item.id, 'mono']);
    if (type === 'transactions') cells.push([item.idempotency_key, 'mono']);
    cells.push([formatNumber(type === 'accounts' ? item.balance : item.amount), 'number']);
    for (const [value, className] of cells) {
      const cell = document.createElement('td');
      cell.textContent = value ?? '—';
      if (className) cell.className = className;
      row.append(cell);
    }
    fragment.append(row);
  }
  body.replaceChildren(fragment);
}

function refreshDashboard() {
  if (dashboardRequest) return dashboardRequest;
  const tasks = [
    fetchJson('/health', { allowUnavailable: true }).then(renderHealth, () => renderHealth(null)),
    fetchJson('/api/metrics').then(renderMetrics, () => renderMetrics(null))
  ];
  if (view === 'overview') {
    tasks.push(fetchJson('/api/transactions?limit=10')
      .then(result => renderRows($('recentRows'), result.transactions, 'recent'))
      .catch(() => tableMessage($('recentRows'), 5, 'Recent transactions unavailable.')));
  }

  const refreshButton = $('refreshBtn');
  refreshButton.setAttribute('aria-busy', 'true');
  dashboardRequest = Promise.allSettled(tasks).then(() => {
    refreshButton.removeAttribute('aria-busy');
    $('syncStatus').textContent = 'Last checked at ' + timeFormat.format(Date.now()) +
      ($('autoRefresh').checked ? ' · Refreshes every 5 seconds' : ' · Auto-refresh paused');
    dashboardRequest = null;
  });
  return dashboardRequest;
}

async function loadLedger({ background = false } = {}) {
  if (background && ledgerRequest) return;
  ledgerRequest?.abort();
  const controller = new window.AbortController();
  ledgerRequest = controller;
  const type = recordType;
  const accounts = type === 'accounts';
  const columns = accounts ? 3 : 6;
  const body = $(accounts ? 'accountRows' : 'transactionRows');
  if (!background) {
    $('ledgerSummary').textContent = 'Loading…';
    tableMessage(body, columns, 'Loading ' + type + '…');
  }
  try {
    const data = await fetchJson('/api/' + type + '?' + filters, { signal: controller.signal });
    if (ledgerRequest !== controller || controller.signal.aborted) return;
    const rows = data[type];
    renderRows(body, rows, type);
    const summary = rows.length + (rows.length === 1 ? ' row shown' : ' rows shown');
    if ($('ledgerSummary').textContent !== summary) $('ledgerSummary').textContent = summary;
  } catch {
    if (!controller.signal.aborted) {
      tableMessage(body, columns, 'Ledger unavailable. Try Refresh.');
      $('ledgerSummary').textContent = 'Could not load ' + type;
    }
  } finally {
    if (ledgerRequest === controller) ledgerRequest = null;
  }
}

function applyFilters() {
  filters = new URLSearchParams({ limit: $('filterLimit').value });
  for (const [id, parameter] of [['filterTenant', 'tenant_id'], ['filterAccount', 'account_id']]) {
    const value = $(id).value.trim();
    if (value) filters.set(parameter, value);
  }
  loadLedger();
}

function generateKey() {
  const bytes = window.crypto.getRandomValues(new Uint8Array(16));
  return 'ui_' + Array.from(bytes, byte => byte.toString(16).padStart(2, '0')).join('');
}

function formRequest() {
  for (const id of ['tenantId', 'accountId', 'idempotencyKey']) {
    $(id).value = $(id).value.trim();
  }
  if (!$('txForm').reportValidity()) return null;
  return {
    tenantId: $('tenantId').value,
    accountId: $('accountId').value,
    amount: Number($('amount').value),
    key: $('idempotencyKey').value,
    useHeaders: $('useHeaders').checked
  };
}

async function postTransaction(request) {
  const headers = { 'Content-Type': 'application/json' };
  const body = { account_id: request.accountId, amount: request.amount };
  if (request.useHeaders) {
    headers['x-tenant-id'] = request.tenantId;
    headers['x-idempotency-key'] = request.key;
  } else {
    body.tenant_id = request.tenantId;
    body.idempotency_key = request.key;
  }
  try {
    const res = await fetch('/transactions', {
      method: 'POST', headers, body: JSON.stringify(body), signal: window.AbortSignal.timeout(15000)
    });
    const raw = await res.text();
    let response = raw;
    try {
      response = JSON.parse(raw);
    } catch {
      // A gateway or proxy can return a non-JSON error.
    }
    return { status: res.status, retryAfter: res.headers.get('retry-after') || undefined, response };
  } catch (error) {
    return { status: 0, response: { error: error.message } };
  }
}

function appendTrace(label, status, elapsed, details) {
  const list = $('requestLog');
  list.querySelector('.empty')?.remove();
  const entry = document.createElement('details');
  entry.className = 'trace-entry';
  entry.open = true;
  const summary = document.createElement('summary');
  const badge = document.createElement('span');
  badge.className = 'trace-state';
  const outcomes = {
    0: 'Connection failed', 202: 'Accepted', 400: 'Invalid request',
    409: 'Already in progress', 422: 'Request key already used',
    429: 'Too many requests', 503: 'Service unavailable'
  };
  badge.textContent = status === null ? 'Traffic test' : outcomes[status] || 'HTTP ' + status;
  if (status > 0) badge.title = 'HTTP ' + status;
  if (status !== null) badge.dataset.tone = status === 202 ? 'good' : status === 409 || status === 429 ? 'warn' : 'bad';
  const metadata = document.createElement('small');
  metadata.textContent = Math.round(elapsed) + ' ms · ' + timeFormat.format(Date.now());
  const pre = document.createElement('pre');
  pre.textContent = JSON.stringify(details, null, 2);
  summary.append(badge, label, metadata);
  entry.append(summary, pre);
  for (const previous of list.children) previous.open = false;
  list.prepend(entry);
  if (list.children.length > 40) list.lastElementChild.remove();
  $('clearLogBtn').disabled = false;
  $('requestStatus').textContent = label + ' finished: ' + badge.textContent;
}

function setSending(value) {
  sending = value;
  $('requestFields').disabled = value;
  for (const button of actionButtons) {
    const { action } = button.dataset;
    button.disabled = value || (action === 'replay' && !lastRequest) ||
      (action === 'mismatch' && !lastRequestAccepted);
  }
}

async function runLab(action) {
  if (sending) return;
  const previous = action === 'replay' || action === 'mismatch';
  const request = previous ? lastRequest : formRequest();
  if (!request) return;
  if (action === 'race' || action === 'burst') {
    const count = action === 'race' ? 20 : 120;
    if (!window.confirm('Send ' + count + ' requests to ' + request.tenantId + ' / ' + request.accountId + '?')) return;
  }

  const start = performance.now();
  const labels = {
    submit: 'Submit transaction', replay: 'Resend last request', mismatch: 'Resend with a different amount',
    race: 'Send 20 copies at once', burst: 'Send 120 distinct requests'
  };
  $('requestStatus').textContent = labels[action] + ' in progress.';
  if (action === 'submit') {
    lastRequest = request;
    lastRequestAccepted = false;
  }
  setSending(true);
  try {
    if (action === 'race' || action === 'burst') {
      const race = action === 'race';
      const key = generateKey();
      const count = race ? 20 : 120;
      const results = await Promise.all(Array.from({ length: count }, () =>
        postTransaction({ ...request, key: race ? key : generateKey() })
      ));
      const breakdown = {};
      for (const result of results) {
        const status = result.status || 'Network error';
        breakdown[status] = (breakdown[status] || 0) + 1;
      }
      appendTrace(labels[action], null, performance.now() - start, {
        tenant_id: request.tenantId,
        account_id: request.accountId,
        idempotency_key: race ? key : undefined,
        status_breakdown: breakdown
      });
      return;
    }

    const amount = action === 'mismatch' ? (request.amount === 1 ? 2 : request.amount - 1) : request.amount;
    const result = await postTransaction({ ...request, amount });
    appendTrace(labels[action], result.status, performance.now() - start, {
      http_status: result.status || undefined,
      idempotency_key: request.key,
      retry_after: result.retryAfter,
      response: result.response
    });
    if (result.status === 202 && (action === 'submit' || action === 'replay')) lastRequestAccepted = true;
    if (action === 'submit' && result.status === 202) $('idempotencyKey').value = generateKey();
  } finally {
    setSending(false);
    refreshDashboard();
  }
}

$('idempotencyKey').value = generateKey();
$('newKeyBtn').addEventListener('click', () => { $('idempotencyKey').value = generateKey(); });
$('txForm').addEventListener('submit', event => {
  event.preventDefault();
  runLab('submit');
});
for (const button of actionButtons) button.addEventListener('click', () => runLab(button.dataset.action));
$('clearLogBtn').addEventListener('click', () => {
  const empty = document.createElement('p');
  empty.className = 'empty';
  empty.textContent = 'No requests in the log.';
  $('requestLog').replaceChildren(empty);
  $('clearLogBtn').disabled = true;
  $('requestStatus').textContent = 'Request log cleared.';
});

for (const button of recordButtons) {
  button.addEventListener('click', () => {
    recordType = button.dataset.record;
    for (const item of recordButtons) item.setAttribute('aria-pressed', String(item === button));
    $('transactionTable').hidden = recordType !== 'transactions';
    $('accountTable').hidden = recordType !== 'accounts';
    loadLedger();
  });
}
$('filters').addEventListener('submit', event => {
  event.preventDefault();
  applyFilters();
});
$('filters').addEventListener('reset', () => window.queueMicrotask(applyFilters));
$('refreshBtn').addEventListener('click', () => {
  refreshDashboard();
  if (view === 'ledger') loadLedger();
});
$('autoRefresh').addEventListener('change', () => refreshDashboard());
document.querySelector('.skip-link').addEventListener('click', event => {
  event.preventDefault();
  $('main').focus();
});
window.addEventListener('hashchange', showView);
new window.ResizeObserver(drawChart).observe($('chartRegion'));
showView();
refreshDashboard();
setInterval(() => {
  if (!$('autoRefresh').checked || document.hidden) return;
  refreshDashboard();
  if (view === 'ledger') loadLedger({ background: true });
}, 5000);
