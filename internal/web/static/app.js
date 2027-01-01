(() => {
  const $ = (id) => document.getElementById(id);

  const state = {
    activeTab: 'sim',
    tool: 'splash', // splash | wall | erase
    running: true,
    gridW: 256,
    gridH: 256,
    plan: null,
    config: null,
    nodeAddresses: [],
    lastTelemetry: null,
    history: [],
    maxHistory: 100,
    isDragging: false,
    lastInteractTs: 0,
    benchReport: null,
    benchPollTimer: null,
    frameBusy: false,
  };

  const canvas = $('waterCanvas');
  const ctx = canvas.getContext('2d');
  let offCanvas = document.createElement('canvas');
  let offCtx = offCanvas.getContext('2d');
  let imgData = null;

  function showToast(msg) {
    const el = $('toast');
    el.textContent = msg;
    el.classList.remove('hidden');
    clearTimeout(el._t);
    el._t = setTimeout(() => el.classList.add('hidden'), 2600);
  }

  async function postJSON(url, body) {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body || {}),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      throw new Error(data.error || `HTTP ${res.status}`);
    }
    return data;
  }

  // ---------- Tabs ----------
  document.querySelectorAll('.tab').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.tab').forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');
      state.activeTab = btn.dataset.tab;
      $('tab-sim').classList.toggle('hidden', state.activeTab !== 'sim');
      $('tab-bench').classList.toggle('hidden', state.activeTab !== 'bench');
      if (state.activeTab === 'bench' && state.benchReport) {
        renderBenchCharts(state.benchReport.points);
      }
    });
  });

  // ---------- Initial State Sync ----------
  async function loadInitialState() {
    const res = await fetch('/api/state');
    const data = await res.json();
    $('hostCpuBadge').textContent = `${data.numCpu} host CPUs`;
    state.running = data.running;
    $('btnPlayPause').textContent = state.running ? 'Pause' : 'Play';
    $('selStepsPerTick').value = String(data.stepsPerTick || 2);
    applyConfigToControls(data.status.config, data.status.plan);
    if (data.status.history && data.status.history.length) {
      state.history = data.status.history.slice(-state.maxHistory);
    }
  }

  function applyConfigToControls(cfg, plan) {
    if (!cfg) return;
    state.config = cfg;
    state.plan = plan;
    $('rngNodes').value = String(cfg.nodeCount);
    $('valNodes').textContent = String(cfg.nodeCount);
    $('selPartition').value = cfg.partition;
    $('selTransport').value = cfg.transport;
    $('selPreset').value = cfg.preset;
    $('selGrid').value = String(cfg.gridW);
    $('selPrecision').value = cfg.precision || 'f64';
    $('chkOverlap').checked = cfg.overlapHalo !== false;

    document.querySelectorAll('#nodePills .pill').forEach((p) => {
      p.classList.toggle('active', Number(p.dataset.n) === cfg.nodeCount);
    });

    if (cfg.net) {
      $('rngLatency').value = String(cfg.net.latencyMs || 0);
      $('valLatency').textContent = `${(cfg.net.latencyMs || 0).toFixed(1)} ms`;
      $('rngJitter').value = String(cfg.net.jitterMs || 0);
      $('valJitter').textContent = `${(cfg.net.jitterMs || 0).toFixed(1)} ms`;
      $('rngBandwidth').value = String(cfg.net.bandwidthMBps || 0);
      $('valBandwidth').textContent = cfg.net.bandwidthMBps > 0 ? `${cfg.net.bandwidthMBps} MB/s` : 'Unlimited';
      $('rngStraggler').value = String(cfg.net.stragglerFactor || 1);
      $('valStraggler').textContent = `${(cfg.net.stragglerFactor || 1).toFixed(1)}×`;
    }
    rebuildStragglerSelect(cfg.nodeCount, cfg.net ? cfg.net.stragglerNode : -1);
  }

  function rebuildStragglerSelect(nodeCount, selected) {
    const sel = $('selStragglerNode');
    const cur = sel.options.length - 1;
    if (cur !== nodeCount) {
      sel.innerHTML = '<option value="-1">None</option>';
      for (let i = 0; i < nodeCount; i++) {
        const opt = document.createElement('option');
        opt.value = String(i);
        opt.textContent = `Node ${i}`;
        sel.appendChild(opt);
      }
    }
    sel.value = String(selected >= 0 && selected < nodeCount ? selected : -1);
  }

  // ---------- Simulation Controls ----------
  $('btnPlayPause').addEventListener('click', async () => {
    const res = await postJSON('/api/sim/toggle');
    state.running = res.running;
    $('btnPlayPause').textContent = state.running ? 'Pause' : 'Play';
  });

  $('btnStep').addEventListener('click', async () => {
    if (state.running) {
      await postJSON('/api/sim/toggle', { running: false });
      state.running = false;
      $('btnPlayPause').textContent = 'Play';
    }
    await postJSON('/api/sim/step');
    fetchFrame();
  });

  $('btnReset').addEventListener('click', async () => {
    const preset = $('selPreset').value;
    await postJSON('/api/sim/reset', { preset });
    state.history = [];
    showToast(`Reset to ${preset}`);
  });

  $('selPreset').addEventListener('change', async () => {
    const preset = $('selPreset').value;
    await postJSON('/api/sim/reset', { preset });
    state.history = [];
    showToast(`Loaded preset: ${preset}`);
  });

  document.querySelectorAll('.btn.tool').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.btn.tool').forEach((b) => b.classList.remove('active'));
      btn.classList.add('active');
      state.tool = btn.dataset.tool;
    });
  });

  // ---------- Dynamic Reconfiguration ----------
  async function reconfigure(patch) {
    try {
      const status = await postJSON('/api/cluster/reconfigure', patch);
      applyConfigToControls(status.config, status.plan);
      if (patch.nodeCount) {
        showToast(`Migrated live state → ${status.plan.nodeCount} nodes (${status.plan.px}×${status.plan.py})`);
      } else if (patch.transport) {
        showToast(`Switched transport → ${status.config.transport.toUpperCase()}`);
      } else if (patch.partition) {
        showToast(`Repartitioned → ${status.config.partition.toUpperCase()} (${status.plan.px}×${status.plan.py})`);
      } else if (patch.precision) {
        showToast(`Switched solver precision → ${status.config.precision.toUpperCase()}`);
      } else if (typeof patch.overlapHalo === 'boolean') {
        showToast(`Halo overlap → ${status.config.overlapHalo ? 'ON (non-blocking)' : 'OFF (blocking)'}`);
      }
    } catch (err) {
      showToast(`Error: ${err.message}`);
    }
  }

  $('rngNodes').addEventListener('input', () => {
    $('valNodes').textContent = $('rngNodes').value;
  });
  $('rngNodes').addEventListener('change', () => {
    reconfigure({ nodeCount: Number($('rngNodes').value) });
  });
  $('btnNodeMinus').addEventListener('click', () => {
    const cur = Number($('rngNodes').value);
    if (cur > 1) reconfigure({ nodeCount: cur - 1 });
  });
  $('btnNodePlus').addEventListener('click', () => {
    const cur = Number($('rngNodes').value);
    if (cur < 16) reconfigure({ nodeCount: cur + 1 });
  });
  document.querySelectorAll('#nodePills .pill').forEach((p) => {
    p.addEventListener('click', () => reconfigure({ nodeCount: Number(p.dataset.n) }));
  });

  $('selPartition').addEventListener('change', () => {
    reconfigure({ partition: $('selPartition').value });
  });
  $('selTransport').addEventListener('change', () => {
    reconfigure({ transport: $('selTransport').value });
  });
  $('selGrid').addEventListener('change', () => {
    const g = Number($('selGrid').value);
    reconfigure({ gridW: g, gridH: g, reset: true });
    state.history = [];
  });
  $('selStepsPerTick').addEventListener('change', () => {
    postJSON('/api/sim/speed', { stepsPerTick: Number($('selStepsPerTick').value), targetFps: 30 });
  });
  $('selPrecision').addEventListener('change', () => {
    reconfigure({ precision: $('selPrecision').value });
  });
  $('chkOverlap').addEventListener('change', () => {
    reconfigure({ overlapHalo: $('chkOverlap').checked });
  });

  // ---------- Virtual Network & Straggler Controls ----------
  function pushNetConfig() {
    const lat = Number($('rngLatency').value);
    const jit = Number($('rngJitter').value);
    const bw = Number($('rngBandwidth').value);
    const sNode = Number($('selStragglerNode').value);
    const sFac = Number($('rngStraggler').value);
    $('valLatency').textContent = `${lat.toFixed(1)} ms`;
    $('valJitter').textContent = `${jit.toFixed(1)} ms`;
    $('valBandwidth').textContent = bw > 0 ? `${bw} MB/s` : 'Unlimited';
    $('valStraggler').textContent = `${sFac.toFixed(1)}×`;
    postJSON('/api/cluster/net', {
      latencyMs: lat,
      jitterMs: jit,
      bandwidthMBps: bw,
      stragglerNode: sNode,
      stragglerFactor: sFac,
    });
  }

  ['rngLatency', 'rngJitter', 'rngBandwidth', 'selStragglerNode', 'rngStraggler'].forEach((id) => {
    $(id).addEventListener('input', pushNetConfig);
  });

  // ---------- Canvas Interaction (Splash & Wall Brush) ----------
  function canvasToGrid(evt) {
    const rect = canvas.getBoundingClientRect();
    const x = ((evt.clientX - rect.left) / rect.width) * state.gridW;
    const y = ((evt.clientY - rect.top) / rect.height) * state.gridH;
    return { x, y };
  }

  function applyToolAt(evt, force) {
    const now = performance.now();
    if (!force && now - state.lastInteractTs < 45) return;
    state.lastInteractTs = now;
    const { x, y } = canvasToGrid(evt);
    const rad = Math.max(3, state.gridW * 0.025);
    if (state.tool === 'splash') {
      postJSON('/api/interact/splash', { x, y, radius: rad, amplitude: 1.35 });
    } else if (state.tool === 'wall') {
      postJSON('/api/interact/obstacle', { x, y, radius: rad * 0.85, solid: 1 });
    } else if (state.tool === 'erase') {
      postJSON('/api/interact/obstacle', { x, y, radius: rad * 1.1, solid: 0 });
    }
  }

  canvas.addEventListener('pointerdown', (e) => {
    state.isDragging = true;
    canvas.setPointerCapture(e.pointerId);
    applyToolAt(e, true);
  });
  canvas.addEventListener('pointermove', (e) => {
    if (state.isDragging) applyToolAt(e, false);
  });
  canvas.addEventListener('pointerup', () => { state.isDragging = false; });

  // ---------- Binary Frame Fetch & Shaded Water Renderer ----------
  async function fetchFrame() {
    if (state.frameBusy || state.activeTab !== 'sim') return;
    state.frameBusy = true;
    try {
      const res = await fetch('/api/frame');
      if (!res.ok) return;
      const buf = await res.arrayBuffer();
      const dv = new DataView(buf);
      const gw = dv.getUint32(0, true);
      const gh = dv.getUint32(4, true);
      const metaLen = dv.getUint32(16, true);
      const metaStr = new TextDecoder().decode(new Uint8Array(buf, 20, metaLen));
      const meta = JSON.parse(metaStr);

      const n = gw * gh;
      const offEta = 20 + metaLen;
      // Ensure 4-byte alignment copy for Float32Array
      const eta = new Float32Array(buf.slice(offEta, offEta + n * 4));
      const solid = new Uint8Array(buf, offEta + n * 4, n);

      state.gridW = gw;
      state.gridH = gh;
      state.plan = meta.plan;
      state.nodeAddresses = meta.nodeAddresses || [];
      state.lastTelemetry = meta.lastTelemetry;

      if (meta.lastTelemetry) {
        const lastH = state.history[state.history.length - 1];
        if (!lastH || lastH.step !== meta.lastTelemetry.step) {
          state.history.push(meta.lastTelemetry);
          if (state.history.length > state.maxHistory) state.history.shift();
        }
      }

      renderWater(gw, gh, eta, solid, meta);
      updateHUD(meta);
    } catch (_) {
      // Transient fetch error while switching transports
    } finally {
      state.frameBusy = false;
    }
  }

  function renderWater(gw, gh, eta, solid, meta) {
    if (offCanvas.width !== gw || offCanvas.height !== gh) {
      offCanvas.width = gw;
      offCanvas.height = gh;
      imgData = offCtx.createImageData(gw, gh);
    }
    const px = imgData.data;

    for (let y = 0; y < gh; y++) {
      const yUp = y > 0 ? y - 1 : 0;
      const yDn = y < gh - 1 ? y + 1 : gh - 1;
      const row = y * gw;
      const rowUp = yUp * gw;
      const rowDn = yDn * gw;

      for (let x = 0; x < gw; x++) {
        const idx = row + x;
        const o = idx * 4;
        if (solid[idx]) {
          // Dark slate rock / obstacle bevel
          const edge = (x > 0 && !solid[idx - 1]) || (y > 0 && !solid[rowUp + x]);
          px[o] = edge ? 95 : 54;
          px[o + 1] = edge ? 110 : 66;
          px[o + 2] = edge ? 132 : 84;
          px[o + 3] = 255;
          continue;
        }

        const h = eta[idx];
        const xL = x > 0 ? x - 1 : 0;
        const xR = x < gw - 1 ? x + 1 : gw - 1;
        const dx = (eta[row + xR] - eta[row + xL]) * 3.8;
        const dy = (eta[rowDn + x] - eta[rowUp + x]) * 3.8;

        // Directional sun lighting + specular glint
        const invLen = 1.0 / Math.sqrt(dx * dx + dy * dy + 1.0);
        const nx = -dx * invLen;
        const ny = -dy * invLen;
        const nz = invLen;
        const diff = Math.max(0, nx * -0.52 + ny * -0.52 + nz * 0.68);
        const spec = Math.pow(Math.max(0, nx * -0.35 + ny * -0.35 + nz * 0.87), 22);

        // Water depth & crest coloring
        const elev = Math.max(-0.6, Math.min(1.8, h - 1.0));
        const r = Math.min(255, Math.max(0, 12 + elev * 36 + diff * 34 + spec * 215));
        const g = Math.min(255, Math.max(0, 68 + elev * 88 + diff * 95 + spec * 235));
        const b = Math.min(255, Math.max(0, 130 + elev * 75 + diff * 110 + spec * 245));

        px[o] = r;
        px[o + 1] = g;
        px[o + 2] = b;
        px[o + 3] = 255;
      }
    }

    offCtx.putImageData(imgData, 0, 0);
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.drawImage(offCanvas, 0, 0, canvas.width, canvas.height);

    // Draw node partition overlay & optional load heat
    const plan = meta.plan;
    if (!plan) return;
    const sx = canvas.width / gw;
    const sy = canvas.height / gh;
    const showBorders = $('chkBorders').checked;
    const showHeat = $('chkHeat').checked;
    const tel = meta.lastTelemetry;

    if (showHeat && tel && tel.nodes && tel.nodes.length) {
      const maxTot = Math.max(1, ...tel.nodes.map((n) => n.totalNs));
      for (const dom of plan.domains) {
        const nm = tel.nodes[dom.id];
        if (!nm) continue;
        const ratio = nm.computeNs / maxTot;
        const commFrac = nm.commNs / maxTot;
        const r = Math.round(40 + ratio * 215);
        const g = Math.round(180 - ratio * 130);
        const b = Math.round(60 + commFrac * 180);
        ctx.fillStyle = `rgba(${r},${g},${b},0.28)`;
        ctx.fillRect(dom.rect.x0 * sx, dom.rect.y0 * sy, dom.rect.w * sx, dom.rect.h * sy);
      }
    }

    if (showBorders) {
      ctx.save();
      ctx.strokeStyle = 'rgba(125, 211, 252, 0.85)';
      ctx.lineWidth = 1.6;
      ctx.setLineDash([6, 4]);
      for (const dom of plan.domains) {
        const rx = dom.rect.x0 * sx;
        const ry = dom.rect.y0 * sy;
        const rw = dom.rect.w * sx;
        const rh = dom.rect.h * sy;
        ctx.strokeRect(rx, ry, rw, rh);

        // Node label badge
        const nm = tel && tel.nodes ? tel.nodes[dom.id] : null;
        const isStraggler = meta.config && meta.config.net && meta.config.net.stragglerNode === dom.id && meta.config.net.stragglerFactor > 1;
        const label = nm
          ? `N${dom.id}  ${(nm.computeNs / 1e6).toFixed(2)}ms`
          : `N${dom.id}`;
        ctx.font = '600 12px Inter, system-ui, sans-serif';
        const tw = ctx.measureText(label).width + 12;
        ctx.fillStyle = isStraggler ? 'rgba(190, 18, 60, 0.85)' : 'rgba(8, 16, 28, 0.76)';
        ctx.fillRect(rx + 6, ry + 6, tw, 20);
        ctx.fillStyle = isStraggler ? '#ffe4e6' : '#e0f2fe';
        ctx.fillText(label, rx + 12, ry + 20);
      }
      ctx.restore();
    }
  }

  function updateHUD(meta) {
    const cfg = meta.config;
    const plan = meta.plan;
    const tel = meta.lastTelemetry;

    if (cfg) {
      const trEl = $('kpiTransport');
      const precTag = (cfg.precision || 'f64').toUpperCase();
      trEl.textContent = `${cfg.transport === 'tcp' ? 'TCP' : 'SIM'} · ${precTag}`;
      trEl.classList.toggle('tcp', cfg.transport === 'tcp');
    }
    if (plan) {
      $('kpiTopo').textContent = `${plan.nodeCount} (${plan.px}×${plan.py} ${plan.strategy})`;
      $('nodeCountTag').textContent = `${plan.nodeCount} active`;
    }
    $('kpiStep').textContent = String(meta.step || 0);
    $('repartBadge').textContent = `Repartitions: ${meta.repartitions || 0}`;

    if (tel) {
      $('kpiStepMs').textContent = `${(tel.wallNs / 1e6).toFixed(2)} ms`;
      $('kpiMCells').textContent = `${(tel.cellsPerSec / 1e6).toFixed(1)} M/s`;
      $('kpiHalo').textContent = `${(tel.totalHaloBytes / 1024).toFixed(1)} KB/step`;
      $('kpiImbalance').textContent = `${(tel.loadImbalance || 1).toFixed(2)}×`;
      renderNodeList(tel.nodes, meta.nodeAddresses || [], cfg);
      renderHistoryChart();
      renderNodeBarChart(tel.nodes);
    }
  }

  function renderNodeList(nodes, addrs, cfg) {
    const wrap = $('nodeList');
    if (!nodes) return;
    const strag = cfg && cfg.net && cfg.net.stragglerFactor > 1 ? cfg.net.stragglerNode : -1;
    wrap.innerHTML = nodes.map((m) => `
      <div class="node-item ${m.nodeId === strag ? 'straggler' : ''}">
        <div>
          <strong>Node ${m.nodeId}</strong> ${m.nodeId === strag ? '<span style="color:#fb7185">(slow)</span>' : ''}
          <div class="node-addr">${addrs[m.nodeId] || ''}</div>
        </div>
        <div class="node-stat">
          <div style="color:#34d399">comp ${(m.computeNs / 1e6).toFixed(2)}ms</div>
          <div style="color:#fbbf24">comm ${(m.commNs / 1e6).toFixed(2)}ms</div>
        </div>
      </div>
    `).join('');
  }

  // ---------- Mini Live Telemetry Charts ----------
  function prepCanvas(el) {
    const dpr = window.devicePixelRatio || 1;
    const W = el.clientWidth || 320;
    const H = el.clientHeight || 150;
    if (el.width !== Math.round(W * dpr) || el.height !== Math.round(H * dpr)) {
      el.width = Math.round(W * dpr);
      el.height = Math.round(H * dpr);
    }
    const c = el.getContext('2d');
    c.setTransform(dpr, 0, 0, dpr, 0, 0);
    c.clearRect(0, 0, W, H);
    return { c, W, H };
  }

  function renderHistoryChart() {
    const { c, W, H } = prepCanvas($('historyChart'));
    const h = state.history;
    if (h.length < 2) return;
    const pad = { l: 38, r: 8, t: 8, b: 18 };
    const pw = W - pad.l - pad.r;
    const ph = H - pad.t - pad.b;
    const maxMs = Math.max(0.5, ...h.map((d) => d.wallNs / 1e6)) * 1.15;

    c.strokeStyle = '#1b2d47';
    c.fillStyle = '#849ec2';
    c.font = '10px sans-serif';
    c.textAlign = 'right';
    for (let i = 0; i <= 3; i++) {
      const y = pad.t + ph * (1 - i / 3);
      c.beginPath(); c.moveTo(pad.l, y); c.lineTo(W - pad.r, y); c.stroke();
      c.fillText((maxMs * i / 3).toFixed(1), pad.l - 4, y + 3);
    }

    const barW = Math.max(2, pw / state.maxHistory);
    h.forEach((d, i) => {
      const x = pad.l + (i / Math.max(1, h.length - 1)) * (pw - barW);
      let yCur = pad.t + ph;
      const seg = (ns, col) => {
        const sh = ((ns / 1e6) / maxMs) * ph;
        yCur -= sh;
        c.fillStyle = col;
        c.fillRect(x, yCur, barW, sh);
      };
      seg(d.avgComputeNs, '#34d399');
      seg(d.avgCommNs, '#fbbf24');
      seg(d.syncOverheadNs, '#fb7185');
    });
  }

  function renderNodeBarChart(nodes) {
    const { c, W, H } = prepCanvas($('nodeBarChart'));
    if (!nodes || !nodes.length) return;
    const pad = { l: 34, r: 10, t: 8, b: 20 };
    const pw = W - pad.l - pad.r;
    const ph = H - pad.t - pad.b;
    const maxMs = Math.max(0.2, ...nodes.map((n) => (n.computeNs + n.commNs) / 1e6)) * 1.2;

    c.strokeStyle = '#1b2d47';
    c.fillStyle = '#849ec2';
    c.font = '10px sans-serif';
    c.textAlign = 'right';
    for (let i = 0; i <= 3; i++) {
      const y = pad.t + ph * (1 - i / 3);
      c.beginPath(); c.moveTo(pad.l, y); c.lineTo(W - pad.r, y); c.stroke();
      c.fillText((maxMs * i / 3).toFixed(1), pad.l - 4, y + 3);
    }

    const stepW = pw / nodes.length;
    const bw = Math.max(8, Math.min(34, stepW * 0.62));
    nodes.forEach((n, i) => {
      const x = pad.l + i * stepW + (stepW - bw) / 2;
      const compH = ((n.computeNs / 1e6) / maxMs) * ph;
      const commH = ((n.commNs / 1e6) / maxMs) * ph;
      c.fillStyle = '#34d399';
      c.fillRect(x, pad.t + ph - compH, bw, compH);
      c.fillStyle = '#fbbf24';
      c.fillRect(x, pad.t + ph - compH - commH, bw, commH);
      c.fillStyle = '#9bb5d6';
      c.textAlign = 'center';
      c.fillText(`N${n.nodeId}`, x + bw / 2, H - 5);
    });
  }

  // ---------- Benchmark Lab ----------
  $('btnRunBench').addEventListener('click', async () => {
    const gridParts = $('bGrid').value.toLowerCase().split('x').map(Number);
    const nodeCounts = $('bNodes').value.split(',').map((s) => Number(s.trim())).filter((n) => n >= 1);
    const body = {
      suite: $('bSuite').value,
      gridW: gridParts[0] || 384,
      gridH: gridParts[1] || 384,
      nodeCounts,
      steps: Number($('bSteps').value) || 50,
      warmupSteps: 6,
      transport: $('bTransport').value,
      partition: '2d',
      precision: $('bPrecision').value,
      batchSize: Number($('bBatch').value) || 1,
      overlapHalo: $('bOverlap').checked,
      net: { latencyMs: Number($('bLatency').value) || 0, stragglerNode: -1, stragglerFactor: 1 },
    };
    try {
      await postJSON('/api/bench/start', body);
      $('btnRunBench').disabled = true;
      $('btnCancelBench').disabled = false;
      $('benchProgressText').textContent = 'Starting...';
      $('benchProgressBar').style.width = '5%';
      pollBenchmark();
    } catch (err) {
      showToast(`Benchmark error: ${err.message}`);
    }
  });

  $('btnCancelBench').addEventListener('click', async () => {
    await postJSON('/api/bench/cancel');
  });

  function pollBenchmark() {
    clearTimeout(state.benchPollTimer);
    state.benchPollTimer = setTimeout(async () => {
      try {
        const res = await fetch('/api/bench/status');
        const st = await res.json();
        const pct = st.total > 0 ? Math.round((st.done / st.total) * 100) : 0;
        $('benchProgressBar').style.width = `${st.running ? Math.max(8, pct) : (st.report ? 100 : pct)}%`;

        if (st.running) {
          $('benchProgressText').textContent = `Running case ${st.done}/${st.total}...`;
          if (st.partial && st.partial.length) {
            renderBenchTable(st.partial);
            renderBenchCharts(st.partial);
          }
          pollBenchmark();
          return;
        }

        $('btnRunBench').disabled = false;
        $('btnCancelBench').disabled = true;
        if (st.error) {
          $('benchProgressText').textContent = `Failed: ${st.error}`;
          showToast(st.error);
        } else if (st.report) {
          state.benchReport = st.report;
          $('benchProgressText').textContent = `Complete (${st.report.points.length} cases)`;
          $('btnExportCSV').disabled = false;
          $('btnExportJSON').disabled = false;
          renderBenchTable(st.report.points);
          renderBenchCharts(st.report.points);
          showToast('Benchmark complete!');
        }
      } catch (_) {
        pollBenchmark();
      }
    }, 350);
  }

  function renderBenchTable(points) {
    const tbody = document.querySelector('#benchTable tbody');
    tbody.innerHTML = points.map((p) => `
      <tr>
        <td><strong>${p.label}</strong></td>
        <td>${p.nodeCount}</td>
        <td>${p.px}×${p.py}</td>
        <td>${p.gridW}×${p.gridH}</td>
        <td>${p.transport}</td>
        <td>${p.avgStepMs.toFixed(3)}</td>
        <td>${p.p95StepMs.toFixed(3)}</td>
        <td style="color:#34d399">${p.avgComputeMs.toFixed(3)}</td>
        <td style="color:#fbbf24">${p.avgCommMs.toFixed(3)}</td>
        <td style="color:#fb7185">${p.avgSyncMs.toFixed(3)}</td>
        <td>${p.mcellsPerSec.toFixed(2)}</td>
        <td style="color:#38bdf8"><strong>${p.speedup.toFixed(2)}×</strong></td>
        <td>${(p.efficiency * 100).toFixed(1)}%</td>
        <td>${p.haloKBPerStep.toFixed(1)}</td>
      </tr>
    `).join('');
  }

  function renderBenchCharts(points) {
    if (!points || !points.length) return;

    // 1. Speedup vs Ideal chart
    {
      const { c, W, H } = prepCanvas($('bChartSpeedup'));
      const pad = { l: 44, r: 16, t: 20, b: 36 };
      const pw = W - pad.l - pad.r;
      const ph = H - pad.t - pad.b;
      const maxN = Math.max(...points.map((p) => p.nodeCount));
      const maxY = Math.max(1.2, ...points.map((p) => p.speedup), maxN * 0.85) * 1.1;

      c.strokeStyle = '#1b2d47';
      c.fillStyle = '#849ec2';
      c.font = '11px sans-serif';
      c.textAlign = 'right';
      for (let i = 0; i <= 4; i++) {
        const y = pad.t + ph * (1 - i / 4);
        c.beginPath(); c.moveTo(pad.l, y); c.lineTo(W - pad.r, y); c.stroke();
        c.fillText(`${(maxY * i / 4).toFixed(1)}×`, pad.l - 6, y + 4);
      }

      const stepW = pw / points.length;
      const bw = Math.max(14, Math.min(44, stepW * 0.52));

      // Ideal linear line for strong scaling
      if ($('bSuite').value === 'strong') {
        c.save();
        c.strokeStyle = 'rgba(148, 163, 184, 0.45)';
        c.setLineDash([5, 5]);
        c.beginPath();
        points.forEach((p, i) => {
          const cx = pad.l + (i + 0.5) * stepW;
          const cy = pad.t + ph - Math.min(1, p.nodeCount / maxY) * ph;
          if (i === 0) c.moveTo(cx, cy); else c.lineTo(cx, cy);
        });
        c.stroke();
        c.restore();
      }

      points.forEach((p, i) => {
        const x = pad.l + (i + 0.5) * stepW - bw / 2;
        const bh = (p.speedup / maxY) * ph;
        c.fillStyle = p.transport === 'tcp' ? '#34d399' : (p.partition === '1d' ? '#fbbf24' : '#38bdf8');
        c.fillRect(x, pad.t + ph - bh, bw, bh);
        c.fillStyle = '#e6f0ff';
        c.textAlign = 'center';
        c.fillText(`${p.speedup.toFixed(2)}×`, x + bw / 2, pad.t + ph - bh - 5);
        c.fillStyle = '#849ec2';
        c.fillText(p.label, x + bw / 2, H - 12);
      });
    }

    // 2. Stacked Compute / Halo Comm / Sync breakdown
    {
      const { c, W, H } = prepCanvas($('bChartBreakdown'));
      const pad = { l: 48, r: 16, t: 24, b: 36 };
      const pw = W - pad.l - pad.r;
      const ph = H - pad.t - pad.b;
      const maxMs = Math.max(0.2, ...points.map((p) => p.avgStepMs)) * 1.15;

      c.strokeStyle = '#1b2d47';
      c.fillStyle = '#849ec2';
      c.font = '11px sans-serif';
      c.textAlign = 'right';
      for (let i = 0; i <= 4; i++) {
        const y = pad.t + ph * (1 - i / 4);
        c.beginPath(); c.moveTo(pad.l, y); c.lineTo(W - pad.r, y); c.stroke();
        c.fillText((maxMs * i / 4).toFixed(2), pad.l - 6, y + 4);
      }

      const stepW = pw / points.length;
      const bw = Math.max(14, Math.min(44, stepW * 0.52));
      points.forEach((p, i) => {
        const x = pad.l + (i + 0.5) * stepW - bw / 2;
        let yCur = pad.t + ph;
        const seg = (val, col) => {
          const sh = (val / maxMs) * ph;
          yCur -= sh;
          c.fillStyle = col;
          c.fillRect(x, yCur, bw, sh);
        };
        seg(p.avgComputeMs, '#34d399');
        seg(p.avgCommMs, '#fbbf24');
        seg(p.avgSyncMs, '#fb7185');
        c.fillStyle = '#849ec2';
        c.textAlign = 'center';
        c.fillText(p.label, x + bw / 2, H - 12);
      });
    }
  }

  function downloadFile(name, content, mime) {
    const a = document.createElement('a');
    a.href = URL.createObjectURL(new Blob([content], { type: mime }));
    a.download = name;
    a.click();
  }

  $('btnExportJSON').addEventListener('click', () => {
    if (!state.benchReport) return;
    downloadFile(`hydromesh-${state.benchReport.suite}.json`, JSON.stringify(state.benchReport, null, 2), 'application/json');
  });

  $('btnExportCSV').addEventListener('click', () => {
    if (!state.benchReport) return;
    const cols = ['label', 'nodeCount', 'px', 'py', 'gridW', 'gridH', 'partition', 'transport', 'latencyMs', 'avgStepMs', 'avgComputeMs', 'avgCommMs', 'avgSyncMs', 'mcellsPerSec', 'speedup', 'efficiency', 'haloKBPerStep'];
    const lines = [cols.join(',')];
    for (const p of state.benchReport.points) {
      lines.push(cols.map((k) => p[k]).join(','));
    }
    downloadFile(`hydromesh-${state.benchReport.suite}.csv`, lines.join('\n'), 'text/csv');
  });

  // ---------- Main Render Loop ----------
  loadInitialState().then(() => {
    setInterval(fetchFrame, 50); // ~20fps crisp live updates without saturating CPU
    fetchFrame();
  });
})();
