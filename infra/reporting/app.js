const $ = (id) => document.getElementById(id);
const fmt = new Intl.NumberFormat('fr-FR', {maximumFractionDigits: 1});
const isoSlot = (value) => `${value}:00Z`;
const sourceBounds = {
  stream: ['2013-07-01T00:30', '2014-06-30T23:30'],
  batch: ['2014-05-01T00:00', '2014-06-30T23:30']
};
let boundaries = null;
let selectedZone = null;
let activeView = 'history';
let durationStats = [];
let historyRows = [];

function updateSourceControls() {
  const source = $('source').value;
  const [minimum, maximum] = sourceBounds[source];
  $('slot').min = minimum;
  $('slot').max = maximum;
  if (!$('slot').value || $('slot').value < minimum) $('slot').value = minimum;
  if ($('slot').value > maximum) $('slot').value = maximum;
  $('previous-slot').disabled = $('slot').value <= minimum;
  $('next-slot').disabled = $('slot').value >= maximum;
  $('source-help').innerHTML = source === 'stream'
    ? '<strong>Rejeu Kafka :</strong> prévisions produites pendant le passage chronologique du jeu Porto complet, de juillet 2013 à juin 2014. Les mois d’entraînement en font partie.'
    : '<strong>Batch · test :</strong> prévisions calculées séparément sur mai et juin 2014, hors entraînement. C’est cette période qui sert à évaluer la précision du modèle.';
}

function stepSlot(direction) {
  const current = new Date(isoSlot($('slot').value));
  const next = new Date(current.getTime() + direction * 30 * 60 * 1000);
  const [minimum, maximum] = sourceBounds[$('source').value];
  const value = next.toISOString().slice(0, 16);
  if (value < minimum || value > maximum) return;
  $('slot').value = value;
  updateSourceControls();
  loadHistory();
}

function minutes(seconds) {
  return `${fmt.format(seconds / 60)} min`;
}

function renderDurations() {
  const selected = durationStats.find(row => row.zone_id === selectedZone);
  $('duration-selected').innerHTML = selected
    ? `<span>${selected.name}</span><strong>${minutes(selected.mean_seconds)}</strong><small>durée moyenne estimée · ${fmt.format(selected.trip_count)} courses</small>`
    : '<span>Choisissez un arrondissement sur la carte ou dans le tableau.</span>';
  $('duration-rows').innerHTML = durationStats.length
    ? durationStats.map(row => `<tr class="${row.zone_id === selectedZone ? 'active' : ''}" data-zone="${row.zone_id}" tabindex="0"><td>${row.name}<small>${row.zone_id}</small></td><td>${fmt.format(row.trip_count)}</td><td>${minutes(row.mean_seconds)}</td><td>${minutes(row.median_seconds)}</td><td>${minutes(row.p90_seconds)}</td></tr>`).join('')
    : '<tr><td colspan="5">Statistiques indisponibles. Lancez reporting-prepare.ps1.</td></tr>';
  $('duration-rows').querySelectorAll('[data-zone]').forEach(row => {
    const select = () => {
      selectedZone = row.dataset.zone;
      $('zone-select').value = selectedZone;
      renderDurations();
      renderDetails(historyRows);
      drawMap($('map'), historyRows);
    };
    row.addEventListener('click', select);
    row.addEventListener('keydown', event => { if (event.key === 'Enter') select(); });
  });
}

const rejectionLabels = {
  invalid_trip_id: 'Identifiant manquant', duplicate_trip_id: 'Course en double',
  missing_data: 'Donnée signalée manquante', invalid_timestamp: 'Date invalide',
  invalid_polyline: 'Trajectoire invalide', short_polyline: 'Trajectoire trop courte',
  invalid_coordinate: 'Coordonnées invalides', outside_porto_bbox: 'Hors zone Porto',
  unmatched_zone: 'Aucun arrondissement correspondant',
  ambiguous_zone: 'Plusieurs arrondissements correspondants'
};

function renderQuality(data) {
  if (!data.total) {
    $('quality-summary').textContent = 'Bilan indisponible. Lancez reporting-prepare.ps1.';
    return;
  }
  const percent = value => `${fmt.format(value * 100)} %`;
  $('quality-summary').innerHTML = `<div><strong>${fmt.format(data.accepted)}</strong><span>courses acceptées · ${percent(data.accepted / data.total)}</span></div><div><strong>${fmt.format(data.rejected)}</strong><span>courses rejetées · ${percent(data.rejected / data.total)}</span></div>`;
  $('quality-reasons').innerHTML = data.reasons.map(row => `<div><span>${rejectionLabels[row.reason] || row.reason}</span><strong>${fmt.format(row.count)}</strong><small>${percent(row.rate)} du total</small></div>`).join('');
}

async function api(path, options) {
  const response = await fetch(path, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error || `Erreur HTTP ${response.status}`);
  return data;
}

function color(value, max) {
  if (value === undefined || value === null) return '#263947';
  const t = Math.min(1, Math.max(0, value / (max || 1)));
  const a = [45, 86, 90], b = [241, 131, 66];
  return `rgb(${a.map((n, i) => Math.round(n + (b[i] - n) * t)).join(',')})`;
}

function geometryPaths(geometry) {
  if (geometry.type === 'Polygon') return geometry.coordinates;
  if (geometry.type === 'MultiPolygon') return geometry.coordinates.flat();
  return [];
}

function drawMap(element, rows) {
  if (!boundaries) return;
  const all = boundaries.features.flatMap(f => geometryPaths(f.geometry).flat());
  const xs = all.map(p => p[0]), ys = all.map(p => p[1]);
  const minX = Math.min(...xs), maxX = Math.max(...xs), minY = Math.min(...ys), maxY = Math.max(...ys);
  const scale = Math.min(680 / (maxX - minX), 430 / (maxY - minY));
  const ox = (760 - (maxX - minX) * scale) / 2, oy = (500 - (maxY - minY) * scale) / 2;
  const project = p => [ox + (p[0] - minX) * scale, 500 - oy - (p[1] - minY) * scale];
  const values = Object.fromEntries(rows.map(r => [r.zone_id, r]));
  const max = Math.max(1, ...rows.map(r => Math.max(0, r.prediction)));
  element.innerHTML = '';
  for (const feature of boundaries.features) {
    const code = feature.properties.code;
    const row = values[code];
    const path = document.createElementNS('http://www.w3.org/2000/svg', 'path');
    const d = geometryPaths(feature.geometry).map(ring => ring.map((p, i) => {
      const [x, y] = project(p);
      return `${i ? 'L' : 'M'}${x.toFixed(1)},${y.toFixed(1)}`;
    }).join(' ') + ' Z').join(' ');
    path.setAttribute('d', d);
    path.setAttribute('fill', color(row?.prediction, max));
    path.setAttribute('class', `zone-path ${selectedZone === code ? 'selected' : ''}`);
    path.setAttribute('tabindex', '0');
    path.setAttribute('aria-label', `${feature.properties.name_fr}: ${row ? fmt.format(row.prediction) : 'aucune prévision'}`);
    path.innerHTML = `<title>${feature.properties.name_fr} · ${row ? fmt.format(row.prediction) + ' courses prévues' : 'aucune prévision'}</title>`;
    path.addEventListener('click', () => { selectedZone = code; $('zone-select').value = code; renderDetails(rows); renderDurations(); drawMap(element, rows); });
    path.addEventListener('keydown', e => { if (e.key === 'Enter') path.click(); });
    element.appendChild(path);
  }
}

function renderRanking(element, rows) {
  const sorted = [...rows].sort((a, b) => b.prediction - a.prediction);
  const max = Math.max(1, ...sorted.map(r => r.prediction));
  element.innerHTML = sorted.length ? sorted.map((r, i) => `<button class="rank-row" data-code="${r.zone_id}"><span class="rank-num">${String(i + 1).padStart(2, '0')}</span><span class="rank-name"><strong>${r.name}</strong><small>${r.zone_id}</small></span><span class="rank-bar"><i style="width:${Math.max(1, 100 * Math.max(0, r.prediction) / max)}%"></i></span><strong class="rank-value">${fmt.format(r.prediction)}</strong></button>`).join('') : '<p class="empty">Aucune prévision pour ce créneau.</p>';
  element.querySelectorAll('[data-code]').forEach(button => button.addEventListener('click', () => {
    selectedZone = button.dataset.code;
    $('zone-select').value = selectedZone;
    renderDetails(rows);
    renderDurations();
    drawMap(activeView === 'replay' ? $('live-map') : $('map'), rows);
  }));
}

function renderDetails(rows) {
  const total = rows.reduce((n, r) => n + r.prediction, 0);
  const best = [...rows].sort((a, b) => b.prediction - a.prediction)[0];
  const selected = rows.find(r => r.zone_id === selectedZone) || best;
  if (!selected) { $('insight-body').innerHTML = '<p class="empty">Choisissez un créneau contenant des prévisions.</p>'; return; }
  selectedZone = selected.zone_id;
  const share = total > 0 ? selected.prediction / total * 100 : 0;
  const delta = selected.previous_prediction == null ? null : selected.prediction - selected.previous_prediction;
  $('insight-body').innerHTML = `<div class="insight-place"><strong>${selected.name}</strong><small>${selected.zone_id}</small></div><div class="insight-number">${fmt.format(selected.prediction)}<span>départs prévus pour ce créneau</span></div><p>Part du total prévu : <strong>${fmt.format(share)} %</strong></p><p>${selected.actual == null ? 'Comptage Gold indisponible.' : `Départs observés : <strong>${fmt.format(selected.actual)}</strong>`}</p>${delta == null ? '' : `<p>Par rapport au créneau précédent : <strong>${delta >= 0 ? '+' : ''}${fmt.format(delta)}</strong></p>`}`;
  renderDurations();
  loadTrend();
}

function drawChart(rows) {
  const svg = $('chart');
  svg.innerHTML = '';
  if (!rows.length) { svg.innerHTML = '<text x="380" y="105" text-anchor="middle" fill="#7f969f">Aucune série disponible</text>'; return; }
  const values = rows.flatMap(r => r.actual == null ? [r.prediction] : [r.prediction, r.actual]);
  const max = Math.max(1, ...values), min = Math.min(0, ...values);
  const points = rows.map((r, i) => [40 + i * 680 / Math.max(1, rows.length - 1), 170 - (r.prediction - min) / (max - min) * 125]);
  const poly = document.createElementNS('http://www.w3.org/2000/svg', 'polyline');
  poly.setAttribute('points', points.map(p => p.join(',')).join(' '));
  poly.setAttribute('fill', 'none'); poly.setAttribute('stroke', '#f19b66'); poly.setAttribute('stroke-width', '3');
  poly.setAttribute('stroke-linecap', 'round'); poly.setAttribute('stroke-linejoin', 'round');
  svg.appendChild(poly);
  const actual = rows.map((r, i) => r.actual == null ? null : [points[i][0], 170 - (r.actual - min) / (max - min) * 125]);
  const actualLine = document.createElementNS('http://www.w3.org/2000/svg', 'polyline');
  actualLine.setAttribute('points', actual.filter(Boolean).map(p => p.join(',')).join(' '));
  actualLine.setAttribute('fill', 'none'); actualLine.setAttribute('stroke', '#8fd1c1');
  actualLine.setAttribute('stroke-width', '2'); actualLine.setAttribute('stroke-dasharray', '5 5');
  svg.appendChild(actualLine);
  for (const y of [45, 107, 170]) {
    const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
    for (const [key, value] of Object.entries({x1:40,x2:720,y1:y,y2:y,stroke:'#253944','stroke-dasharray':'3 6'})) line.setAttribute(key, value);
    svg.insertBefore(line, poly);
  }
}

async function loadTrend() {
  if (!selectedZone) return;
  const end = new Date(isoSlot($('slot').value));
  const begin = new Date(end.getTime() - 7 * 86400000);
  $('trend-title').textContent = `Prévu et observé · ${$('zone-select').selectedOptions[0]?.textContent || selectedZone}`;
  try {
    const rows = await api(`/api/series?source=${$('source').value}&zone=${encodeURIComponent(selectedZone)}&from=${encodeURIComponent(begin.toISOString())}&to=${encodeURIComponent(end.toISOString())}`);
    drawChart(rows);
  } catch { drawChart([]); }
}

async function loadHistory() {
  try {
    const data = await api(`/api/slot?source=${$('source').value}&slot=${encodeURIComponent(isoSlot($('slot').value))}`);
    const rows = data.zones;
    historyRows = rows;
    const total = rows.reduce((n, r) => n + r.prediction, 0);
    const actuals = rows.filter(r => r.actual != null);
    const top = [...rows].sort((a, b) => b.prediction - a.prediction)[0];
    $('total').textContent = rows.length ? fmt.format(total) : '—';
    $('top-zone').textContent = top?.name || '—';
    $('top-share').textContent = top && total > 0 ? `${fmt.format(top.prediction / total * 100)} % de la demande prévue` : '—';
    $('actual-total').textContent = actuals.length === 16 ? fmt.format(actuals.reduce((n, r) => n + r.actual, 0)) : '—';
    drawMap($('map'), rows); renderRanking($('ranking'), rows); renderDetails(rows);
  } catch (error) { $('ranking').innerHTML = `<p class="empty">${error.message}</p>`; }
}

async function pollReplay() {
  try {
    const state = await api('/api/replay/status');
    $('run-state').textContent = {idle:'Prêt',starting:'Démarrage',running:'En cours',complete:'Terminé',error:'Erreur'}[state.status];
    $('run-id').textContent = state.run_id || '—';
    $('published').textContent = fmt.format(state.published);
    $('replay-status').textContent = state.message;
    $('play').disabled = ['starting','running'].includes(state.status);
    const data = await api('/api/slot?source=demo');
    $('live-slot').textContent = data.slot?.replace('T',' ').slice(0,16) || '—';
    $('live-count').textContent = `${data.zones.length} / 16`;
    drawMap($('live-map'), data.zones); renderRanking($('live-ranking'), data.zones);
  } catch (error) { $('replay-status').textContent = error.message; }
}

document.querySelectorAll('.nav').forEach(button => button.addEventListener('click', () => {
  activeView = button.dataset.view;
  document.querySelectorAll('.nav').forEach(item => item.classList.toggle('active', item === button));
  $('history-view').hidden = activeView !== 'history';
  $('replay-view').hidden = activeView !== 'replay';
  $('crumb').textContent = activeView === 'history' ? 'ANALYSE HISTORIQUE' : 'REJEU EN DIRECT';
  if (activeView === 'replay') pollReplay();
}));
$('load').addEventListener('click', loadHistory);
$('source').addEventListener('change', () => { updateSourceControls(); loadHistory(); });
$('slot').addEventListener('change', updateSourceControls);
$('previous-slot').addEventListener('click', () => stepSlot(-1));
$('next-slot').addEventListener('click', () => stepSlot(1));
$('zone-select').addEventListener('change', () => { selectedZone = $('zone-select').value; renderDetails(historyRows); drawMap($('map'), historyRows); });
$('play').addEventListener('click', async () => {
  try { await api('/api/replay/start', {method:'POST'}); pollReplay(); }
  catch (error) { $('replay-status').textContent = error.message; }
});

async function init() {
  updateSourceControls();
  try {
    boundaries = await api('/api/zones');
    $('zone-select').innerHTML = boundaries.features.map(f => `<option value="${f.properties.code}">${f.properties.name_fr}</option>`).join('');
    selectedZone = boundaries.features[0]?.properties.code;
    try { durationStats = await api('/api/durations'); }
    catch { durationStats = []; }
    renderDurations();
    try { renderQuality(await api('/api/quality')); }
    catch { renderQuality({total: 0}); }
    await loadHistory();
    await pollReplay();
  } catch (error) { $('ranking').innerHTML = `<p class="empty">${error.message}</p>`; }
  setInterval(() => { if (activeView === 'replay') pollReplay(); }, 5000);
}
init();
