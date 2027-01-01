package bench

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"html/template"
	"os"
	"strings"
)

// FormatASCII renders a clean terminal summary table of benchmark results.
func FormatASCII(rep *Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n=== HydroMesh Distributed Benchmark (%s) ===\n", strings.ToUpper(string(rep.Suite)))
	fmt.Fprintf(&b, "Host: %d CPUs | %s (%s/%s) | Steps: %d (+%d warmup) | Preset: %s | Prec: %s | Overlap: %v | Batch: %d\n\n",
		rep.NumCPU, rep.GoVersion, rep.GOOS, rep.GOARCH, rep.Config.Steps, rep.Config.WarmupSteps, rep.Config.Preset,
		rep.Config.Precision, rep.Config.OverlapHalo, rep.Config.BatchSize)

	header := fmt.Sprintf("%-18s %4s %-6s %-9s %-4s %8s %8s %8s %8s %8s %7s %7s %8s",
		"Case", "N", "Topo", "Grid", "Mode", "Step(ms)", "Comp(ms)", "Comm(ms)", "Sync(ms)", "MCell/s", "Speedup", "Eff(%)", "Halo(KB)")
	b.WriteString(header + "\n")
	b.WriteString(strings.Repeat("-", len(header)) + "\n")

	for _, p := range rep.Points {
		topo := fmt.Sprintf("%dx%d", p.Px, p.Py)
		grid := fmt.Sprintf("%dx%d", p.GridW, p.GridH)
		fmt.Fprintf(&b, "%-18s %4d %-6s %-9s %-4s %8.3f %8.3f %8.3f %8.3f %8.2f %6.2fx %6.1f%% %8.1f\n",
			p.Label, p.NodeCount, topo, grid, p.Transport,
			p.AvgStepMs, p.AvgComputeMs, p.AvgCommMs, p.AvgSyncMs,
			p.MCellsPerSec, p.Speedup, p.Efficiency*100.0, p.HaloKBPerStep)
	}
	b.WriteString("\n")
	return b.String()
}

// WriteJSON exports the benchmark report to a pretty-printed JSON file.
func WriteJSON(path string, rep *Report) error {
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

// WriteCSV exports the benchmark points as a CSV spreadsheet.
func WriteCSV(path string, rep *Report) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	if err := w.Write([]string{
		"label", "node_count", "px", "py", "grid_w", "grid_h", "total_cells",
		"partition", "transport", "precision", "overlap_halo", "batch_size", "latency_ms", "steps",
		"avg_step_ms", "p50_step_ms", "p95_step_ms",
		"avg_compute_ms", "avg_comm_ms", "avg_sync_ms", "comm_ratio",
		"mcells_per_sec", "halo_kb_per_step", "speedup", "efficiency", "load_imbalance",
	}); err != nil {
		return err
	}

	for _, p := range rep.Points {
		row := []string{
			p.Label,
			fmt.Sprintf("%d", p.NodeCount),
			fmt.Sprintf("%d", p.Px),
			fmt.Sprintf("%d", p.Py),
			fmt.Sprintf("%d", p.GridW),
			fmt.Sprintf("%d", p.GridH),
			fmt.Sprintf("%d", p.TotalCells),
			string(p.Partition),
			string(p.Transport),
			string(p.Precision),
			fmt.Sprintf("%t", p.OverlapHalo),
			fmt.Sprintf("%d", p.BatchSize),
			fmt.Sprintf("%.3f", p.LatencyMs),
			fmt.Sprintf("%d", p.Steps),
			fmt.Sprintf("%.4f", p.AvgStepMs),
			fmt.Sprintf("%.4f", p.P50StepMs),
			fmt.Sprintf("%.4f", p.P95StepMs),
			fmt.Sprintf("%.4f", p.AvgComputeMs),
			fmt.Sprintf("%.4f", p.AvgCommMs),
			fmt.Sprintf("%.4f", p.AvgSyncMs),
			fmt.Sprintf("%.4f", p.CommRatio),
			fmt.Sprintf("%.3f", p.MCellsPerSec),
			fmt.Sprintf("%.2f", p.HaloKBPerStep),
			fmt.Sprintf("%.3f", p.Speedup),
			fmt.Sprintf("%.4f", p.Efficiency),
			fmt.Sprintf("%.3f", p.LoadImbalance),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	return w.Error()
}

// WriteHTML writes a standalone interactive HTML benchmark report with embedded charts.
func WriteHTML(path string, rep *Report) error {
	jsonBytes, err := json.Marshal(rep)
	if err != nil {
		return err
	}
	tpl, err := template.New("report").Parse(htmlReportTemplate)
	if err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return tpl.Execute(f, map[string]any{
		"Suite":     strings.ToUpper(string(rep.Suite)),
		"ReportJSON": template.JS(jsonBytes),
	})
}

const htmlReportTemplate = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>HydroMesh Benchmark Report — {{.Suite}}</title>
<style>
  :root { --bg:#0b1220; --panel:#111b2e; --border:#1e2d48; --text:#e2ecff; --muted:#8fa5c7; --accent:#38bdf8; --green:#34d399; --amber:#fbbf24; --rose:#fb7185; }
  * { box-sizing:border-box; }
  body { margin:0; padding:28px; font-family:Inter,system-ui,Segoe UI,sans-serif; background:var(--bg); color:var(--text); }
  h1 { margin:0 0 6px; font-size:24px; }
  .meta { color:var(--muted); font-size:13px; margin-bottom:22px; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(420px,1fr)); gap:18px; margin-bottom:22px; }
  .card { background:var(--panel); border:1px solid var(--border); border-radius:12px; padding:16px; }
  .card h2 { margin:0 0 10px; font-size:15px; color:#cbd5e1; }
  canvas { width:100%; height:260px; display:block; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { padding:9px 10px; border-bottom:1px solid var(--border); text-align:right; }
  th:first-child, td:first-child { text-align:left; }
  th { color:var(--muted); font-weight:600; font-size:12px; text-transform:uppercase; }
</style>
</head>
<body>
  <h1>HydroMesh Distributed Scaling Benchmark — {{.Suite}}</h1>
  <div class="meta" id="meta"></div>
  <div class="grid">
    <div class="card"><h2>Speedup &amp; Throughput (MCells/s)</h2><canvas id="cSpeedup"></canvas></div>
    <div class="card"><h2>Step Breakdown: Compute vs Halo Comm vs Sync (ms)</h2><canvas id="cBreakdown"></canvas></div>
  </div>
  <div class="card">
    <h2>Detailed Benchmark Results</h2>
    <table id="tbl"><thead><tr>
      <th>Case</th><th>Nodes</th><th>Topo</th><th>Grid</th><th>Mode</th>
      <th>Avg Step (ms)</th><th>Compute</th><th>Halo Comm</th><th>Sync</th>
      <th>MCells/s</th><th>Speedup</th><th>Efficiency</th><th>Halo (KB)</th>
    </tr></thead><tbody></tbody></table>
  </div>
<script>
const report = {{.ReportJSON}};
document.getElementById('meta').textContent =
  'Suite: ' + report.suite + ' • CPUs: ' + report.numCpu + ' • ' + report.goVersion +
  ' (' + report.goos + '/' + report.goarch + ') • Steps: ' + report.config.steps + ' • ' + report.timestamp;

const tbody = document.querySelector('#tbl tbody');
for (const p of report.points) {
  const tr = document.createElement('tr');
  tr.innerHTML = '<td>'+p.label+'</td><td>'+p.nodeCount+'</td><td>'+p.px+'x'+p.py+'</td>'
    +'<td>'+p.gridW+'x'+p.gridH+'</td><td>'+p.transport+'</td>'
    +'<td>'+p.avgStepMs.toFixed(3)+'</td><td>'+p.avgComputeMs.toFixed(3)+'</td>'
    +'<td>'+p.avgCommMs.toFixed(3)+'</td><td>'+p.avgSyncMs.toFixed(3)+'</td>'
    +'<td>'+p.mcellsPerSec.toFixed(2)+'</td><td>'+p.speedup.toFixed(2)+'x</td>'
    +'<td>'+(p.efficiency*100).toFixed(1)+'%</td><td>'+p.haloKBPerStep.toFixed(1)+'</td>';
  tbody.appendChild(tr);
}

function drawBars(canvasId, seriesFn) {
  const c = document.getElementById(canvasId);
  const dpr = window.devicePixelRatio || 1;
  c.width = c.clientWidth * dpr; c.height = c.clientHeight * dpr;
  const ctx = c.getContext('2d'); ctx.scale(dpr, dpr);
  const W = c.clientWidth, H = c.clientHeight;
  seriesFn(ctx, W, H);
}

drawBars('cSpeedup', (ctx, W, H) => {
  const pts = report.points;
  const pad = { l: 48, r: 16, t: 18, b: 36 };
  const pw = W - pad.l - pad.r, ph = H - pad.t - pad.b;
  const maxY = Math.max(1.2, ...pts.map(p => p.speedup)) * 1.15;
  ctx.strokeStyle = '#1e2d48'; ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + ph * (1 - i/4);
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(W-pad.r, y); ctx.stroke();
    ctx.fillStyle = '#8fa5c7'; ctx.font = '11px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxY*i/4).toFixed(1)+'x', pad.l-6, y+4);
  }
  const bw = Math.max(14, (pw / pts.length) * 0.56);
  pts.forEach((p, i) => {
    const x = pad.l + (i + 0.5) * (pw / pts.length) - bw/2;
    const h = (p.speedup / maxY) * ph;
    ctx.fillStyle = '#38bdf8';
    ctx.fillRect(x, pad.t + ph - h, bw, h);
    ctx.fillStyle = '#e2ecff'; ctx.font = '11px sans-serif'; ctx.textAlign = 'center';
    ctx.fillText(p.speedup.toFixed(2)+'x', x + bw/2, pad.t + ph - h - 5);
    ctx.fillStyle = '#8fa5c7';
    ctx.fillText(p.label, x + bw/2, H - 12);
  });
});

drawBars('cBreakdown', (ctx, W, H) => {
  const pts = report.points;
  const pad = { l: 52, r: 16, t: 24, b: 36 };
  const pw = W - pad.l - pad.r, ph = H - pad.t - pad.b;
  const maxY = Math.max(0.1, ...pts.map(p => p.avgStepMs)) * 1.15;
  ctx.strokeStyle = '#1e2d48'; ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + ph * (1 - i/4);
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(W-pad.r, y); ctx.stroke();
    ctx.fillStyle = '#8fa5c7'; ctx.font = '11px sans-serif'; ctx.textAlign = 'right';
    ctx.fillText((maxY*i/4).toFixed(2), pad.l-6, y+4);
  }
  const bw = Math.max(14, (pw / pts.length) * 0.56);
  pts.forEach((p, i) => {
    const x = pad.l + (i + 0.5) * (pw / pts.length) - bw/2;
    let yCur = pad.t + ph;
    const drawSeg = (val, col) => {
      const h = (val / maxY) * ph;
      yCur -= h;
      ctx.fillStyle = col;
      ctx.fillRect(x, yCur, bw, h);
    };
    drawSeg(p.avgComputeMs, '#34d399');
    drawSeg(p.avgCommMs, '#fbbf24');
    drawSeg(p.avgSyncMs, '#fb7185');
    ctx.fillStyle = '#8fa5c7'; ctx.font = '11px sans-serif'; ctx.textAlign = 'center';
    ctx.fillText(p.label, x + bw/2, H - 12);
  });
  const legend = [['Compute', '#34d399'], ['Halo Comm', '#fbbf24'], ['Sync', '#fb7185']];
  let lx = pad.l;
  legend.forEach(([name, col]) => {
    ctx.fillStyle = col; ctx.fillRect(lx, 6, 10, 10);
    ctx.fillStyle = '#cbd5e1'; ctx.textAlign = 'left'; ctx.fillText(name, lx+14, 15);
    lx += 92;
  });
});
</script>
</body>
</html>`
