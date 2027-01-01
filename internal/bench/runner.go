package bench

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sort"
	"time"

	"hydromesh/internal/cluster"
	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
)

// SuiteType identifies which distributed scaling experiment to execute.
type SuiteType string

const (
	SuiteStrong    SuiteType = "strong"    // Fixed global grid size, varying node counts N
	SuiteWeak      SuiteType = "weak"      // Fixed cells per node (global grid grows with N)
	SuitePartition SuiteType = "partition" // Compare 2D Grid vs 1D Strips halo communication
	SuiteLatency   SuiteType = "latency"   // Sweep simulated network latency at fixed N
	SuiteTransport SuiteType = "transport" // Compare Simulated in-process vs Real TCP OS processes
	SuiteOverlap   SuiteType = "overlap"   // Compare Blocking vs Non-Blocking Overlapped Halos across latencies
	SuitePrecision SuiteType = "precision" // Compare float64 vs float32 precision across node counts
)

// Config configures a benchmark run.
type Config struct {
	Suite           SuiteType             `json:"suite"`
	GridW           int                   `json:"gridW"`
	GridH           int                   `json:"gridH"`
	Steps           int                   `json:"steps"`
	WarmupSteps     int                   `json:"warmupSteps"`
	NodeCounts      []int                 `json:"nodeCounts"`
	LatenciesMs     []float64             `json:"latenciesMs,omitempty"`
	Partition       partition.Strategy    `json:"partition"`
	Transport       cluster.TransportMode `json:"transport"`
	Preset          physics.PresetName    `json:"preset"`
	Precision       physics.Precision     `json:"precision"`
	OverlapHalo     bool                  `json:"overlapHalo"`
	BatchSize       int                   `json:"batchSize"`
	Net             cluster.NetConfig     `json:"net"`
	WorkerBinary    string                `json:"-"`
	ExternalWorkers []string              `json:"externalWorkers,omitempty"`
}

// DefaultConfig returns sensible defaults for a quick, clear scaling benchmark.
func DefaultConfig(suite SuiteType) Config {
	numCPU := runtime.NumCPU()
	counts := []int{1, 2, 4}
	if numCPU >= 6 {
		counts = append(counts, 6)
	}
	if numCPU >= 8 {
		counts = append(counts, 8)
	}
	if numCPU >= 12 {
		counts = append(counts, 12)
	}
	if numCPU >= 16 {
		counts = append(counts, 16)
	}

	gridW, gridH := 512, 512
	if suite == SuiteWeak {
		gridW, gridH = 192, 192 // base per-node grid for N=1
	}

	return Config{
		Suite:       suite,
		GridW:       gridW,
		GridH:       gridH,
		Steps:       60,
		WarmupSteps: 8,
		NodeCounts:  counts,
		LatenciesMs: []float64{0, 0.25, 0.5, 1.0, 2.0, 4.0},
		Partition:   partition.StrategyGrid2D,
		Transport:   cluster.TransportSimulated,
		Preset:      physics.PresetDamBreak,
		Precision:   physics.PrecisionF64,
		OverlapHalo: true,
		BatchSize:   1,
		Net:         cluster.DefaultNetConfig(),
	}
}

// Point stores aggregated measurements for a single benchmark configuration.
type Point struct {
	Label         string                `json:"label"`
	NodeCount     int                   `json:"nodeCount"`
	Px            int                   `json:"px"`
	Py            int                   `json:"py"`
	GridW         int                   `json:"gridW"`
	GridH         int                   `json:"gridH"`
	TotalCells    int                   `json:"totalCells"`
	Partition     partition.Strategy    `json:"partition"`
	Transport     cluster.TransportMode `json:"transport"`
	Precision     physics.Precision     `json:"precision"`
	OverlapHalo   bool                  `json:"overlapHalo"`
	BatchSize     int                   `json:"batchSize"`
	LatencyMs     float64               `json:"latencyMs"`
	Steps         int                   `json:"steps"`
	TotalWallMs   float64               `json:"totalWallMs"`
	AvgStepMs     float64               `json:"avgStepMs"`
	P50StepMs     float64               `json:"p50StepMs"`
	P95StepMs     float64               `json:"p95StepMs"`
	AvgComputeMs  float64               `json:"avgComputeMs"`
	AvgCommMs     float64               `json:"avgCommMs"`
	AvgSyncMs     float64               `json:"avgSyncMs"`
	CommRatio     float64               `json:"commRatio"`
	MCellsPerSec  float64               `json:"mcellsPerSec"`
	HaloKBPerStep float64               `json:"haloKBPerStep"`
	Speedup       float64               `json:"speedup"`
	Efficiency    float64               `json:"efficiency"`
	LoadImbalance float64               `json:"loadImbalance"`
}

// Report holds the complete results of a benchmark suite execution.
type Report struct {
	Suite     SuiteType `json:"suite"`
	Timestamp string    `json:"timestamp"`
	NumCPU    int       `json:"numCpu"`
	GoVersion string    `json:"goVersion"`
	GOOS      string    `json:"goos"`
	GOARCH    string    `json:"goarch"`
	Config    Config    `json:"config"`
	Points    []Point   `json:"points"`
}

// ProgressFunc is called after each individual benchmark point completes.
type ProgressFunc func(done, total int, pt Point)

type benchCase struct {
	label       string
	nodes       int
	gridW       int
	gridH       int
	partition   partition.Strategy
	transport   cluster.TransportMode
	precision   physics.Precision
	overlapHalo bool
	batchSize   int
	net         cluster.NetConfig
}

// Run executes the configured benchmark suite and computes speedup & efficiency metrics.
func Run(ctx context.Context, cfg Config, onProgress ProgressFunc) (*Report, error) {
	if cfg.Steps <= 0 {
		cfg.Steps = 50
	}
	if cfg.WarmupSteps < 0 {
		cfg.WarmupSteps = 5
	}
	if cfg.GridW <= 0 {
		cfg.GridW = 512
	}
	if cfg.GridH <= 0 {
		cfg.GridH = 512
	}
	if len(cfg.NodeCounts) == 0 {
		cfg.NodeCounts = []int{1, 2, 4, 8}
	}
	if cfg.Preset == "" {
		cfg.Preset = physics.PresetDamBreak
	}
	if cfg.Partition == "" {
		cfg.Partition = partition.StrategyGrid2D
	}
	if cfg.Transport == "" {
		cfg.Transport = cluster.TransportSimulated
	}
	cfg.Precision = physics.NormalizePrecision(cfg.Precision)
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1
	}

	cases := buildCases(cfg)
	points := make([]Point, 0, len(cases))

	for i, bc := range cases {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		pt, err := runSingleCase(ctx, cfg, bc)
		if err != nil {
			return nil, fmt.Errorf("benchmark case %q failed: %w", bc.label, err)
		}
		points = append(points, pt)
		if onProgress != nil {
			onProgress(i+1, len(cases), pt)
		}
	}

	computeScalingMetrics(cfg.Suite, points)

	return &Report{
		Suite:     cfg.Suite,
		Timestamp: time.Now().Format(time.RFC3339),
		NumCPU:    runtime.NumCPU(),
		GoVersion: runtime.Version(),
		GOOS:      runtime.GOOS,
		GOARCH:    runtime.GOARCH,
		Config:    cfg,
		Points:    points,
	}, nil
}

func buildCases(cfg Config) []benchCase {
	var cases []benchCase

	switch cfg.Suite {
	case SuiteWeak:
		// Keep cells per node approximately constant by scaling W and H by sqrt(N).
		for _, n := range cfg.NodeCounts {
			scale := math.Sqrt(float64(n))
			gw := int(math.Round(float64(cfg.GridW) * scale))
			gh := int(math.Round(float64(cfg.GridH) * scale))
			cases = append(cases, benchCase{
				label:       fmt.Sprintf("N=%d (%dx%d)", n, gw, gh),
				nodes:       n,
				gridW:       gw,
				gridH:       gh,
				partition:   cfg.Partition,
				transport:   cfg.Transport,
				precision:   cfg.Precision,
				overlapHalo: cfg.OverlapHalo,
				batchSize:   cfg.BatchSize,
				net:         cfg.Net,
			})
		}

	case SuitePartition:
		for _, strat := range []partition.Strategy{partition.StrategyGrid2D, partition.StrategyStrips1D} {
			for _, n := range cfg.NodeCounts {
				cases = append(cases, benchCase{
					label:       fmt.Sprintf("%s N=%d", strat, n),
					nodes:       n,
					gridW:       cfg.GridW,
					gridH:       cfg.GridH,
					partition:   strat,
					transport:   cfg.Transport,
					precision:   cfg.Precision,
					overlapHalo: cfg.OverlapHalo,
					batchSize:   cfg.BatchSize,
					net:         cfg.Net,
				})
			}
		}

	case SuiteLatency:
		latencies := cfg.LatenciesMs
		if len(latencies) == 0 {
			latencies = []float64{0, 0.25, 0.5, 1.0, 2.0, 4.0}
		}
		n := cfg.NodeCounts[len(cfg.NodeCounts)-1]
		if n < 2 {
			n = 4
		}
		for _, lat := range latencies {
			netCfg := cfg.Net
			netCfg.LatencyMs = lat
			cases = append(cases, benchCase{
				label:       fmt.Sprintf("N=%d lat=%.2fms", n, lat),
				nodes:       n,
				gridW:       cfg.GridW,
				gridH:       cfg.GridH,
				partition:   cfg.Partition,
				transport:   cfg.Transport,
				precision:   cfg.Precision,
				overlapHalo: cfg.OverlapHalo,
				batchSize:   cfg.BatchSize,
				net:         netCfg,
			})
		}

	case SuiteOverlap:
		latencies := cfg.LatenciesMs
		if len(latencies) == 0 {
			latencies = []float64{0, 0.5, 1.0, 2.0, 4.0}
		}
		n := cfg.NodeCounts[len(cfg.NodeCounts)-1]
		if n < 2 {
			n = 4
		}
		for _, ov := range []bool{false, true} {
			tag := "block"
			if ov {
				tag = "ovlp"
			}
			for _, lat := range latencies {
				netCfg := cfg.Net
				netCfg.LatencyMs = lat
				cases = append(cases, benchCase{
					label:       fmt.Sprintf("%s %.2fms", tag, lat),
					nodes:       n,
					gridW:       cfg.GridW,
					gridH:       cfg.GridH,
					partition:   cfg.Partition,
					transport:   cfg.Transport,
					precision:   cfg.Precision,
					overlapHalo: ov,
					batchSize:   cfg.BatchSize,
					net:         netCfg,
				})
			}
		}

	case SuitePrecision:
		for _, prec := range []physics.Precision{physics.PrecisionF64, physics.PrecisionF32} {
			for _, n := range cfg.NodeCounts {
				cases = append(cases, benchCase{
					label:       fmt.Sprintf("%s N=%d", prec, n),
					nodes:       n,
					gridW:       cfg.GridW,
					gridH:       cfg.GridH,
					partition:   cfg.Partition,
					transport:   cfg.Transport,
					precision:   prec,
					overlapHalo: cfg.OverlapHalo,
					batchSize:   cfg.BatchSize,
					net:         cfg.Net,
				})
			}
		}

	case SuiteTransport:
		for _, tr := range []cluster.TransportMode{cluster.TransportSimulated, cluster.TransportTCP} {
			for _, n := range cfg.NodeCounts {
				cases = append(cases, benchCase{
					label:       fmt.Sprintf("%s N=%d", tr, n),
					nodes:       n,
					gridW:       cfg.GridW,
					gridH:       cfg.GridH,
					partition:   cfg.Partition,
					transport:   tr,
					precision:   cfg.Precision,
					overlapHalo: cfg.OverlapHalo,
					batchSize:   cfg.BatchSize,
					net:         cfg.Net,
				})
			}
		}

	default: // SuiteStrong
		for _, n := range cfg.NodeCounts {
			cases = append(cases, benchCase{
				label:       fmt.Sprintf("N=%d", n),
				nodes:       n,
				gridW:       cfg.GridW,
				gridH:       cfg.GridH,
				partition:   cfg.Partition,
				transport:   cfg.Transport,
				precision:   cfg.Precision,
				overlapHalo: cfg.OverlapHalo,
				batchSize:   cfg.BatchSize,
				net:         cfg.Net,
			})
		}
	}

	return cases
}

func runSingleCase(ctx context.Context, cfg Config, bc benchCase) (Point, error) {
	cCfg := cluster.ClusterConfig{
		GridW:           bc.gridW,
		GridH:           bc.gridH,
		NodeCount:       bc.nodes,
		Partition:       bc.partition,
		Transport:       bc.transport,
		Preset:          cfg.Preset,
		Precision:       bc.precision,
		OverlapHalo:     bc.overlapHalo,
		BatchSize:       bc.batchSize,
		Params:          physics.DefaultParams(),
		Net:             bc.net,
		WorkerBinary:    cfg.WorkerBinary,
		ExternalWorkers: cfg.ExternalWorkers,
	}

	coord, err := cluster.NewCoordinator(ctx, cCfg)
	if err != nil {
		return Point{}, err
	}
	defer coord.Close()

	batchSize := bc.batchSize
	if batchSize <= 0 {
		batchSize = 1
	}

	// Warmup steps to populate caches, CPU frequency boost, and persistent TCP connections
	if cfg.WarmupSteps > 0 {
		if _, err := coord.StepBatch(ctx, cfg.WarmupSteps, false); err != nil {
			return Point{}, err
		}
	}

	stepWallMs := make([]float64, 0, cfg.Steps)
	var sumCompNs, sumCommNs, sumSyncNs, sumHaloBytes int64
	var sumImbalance float64

	tStart := time.Now()
	remaining := cfg.Steps
	for remaining > 0 {
		chunk := batchSize
		if chunk > remaining {
			chunk = remaining
		}
		tel, err := coord.StepBatch(ctx, chunk, false)
		if err != nil {
			return Point{}, err
		}
		perStepMs := float64(tel.WallNs) / 1e6
		for k := 0; k < chunk; k++ {
			stepWallMs = append(stepWallMs, perStepMs)
		}
		sumCompNs += tel.AvgComputeNs * int64(chunk)
		sumCommNs += tel.AvgCommNs * int64(chunk)
		sumSyncNs += tel.SyncOverheadNs * int64(chunk)
		sumHaloBytes += tel.TotalHaloBytes * int64(chunk)
		sumImbalance += tel.LoadImbalance * float64(chunk)
		remaining -= chunk
	}
	totalWallMs := float64(time.Since(tStart).Nanoseconds()) / 1e6

	sort.Float64s(stepWallMs)
	p50 := percentile(stepWallMs, 0.50)
	p95 := percentile(stepWallMs, 0.95)

	nSteps := float64(cfg.Steps)
	avgStepMs := totalWallMs / nSteps
	avgCompMs := float64(sumCompNs) / 1e6 / nSteps
	avgCommMs := float64(sumCommNs) / 1e6 / nSteps
	avgSyncMs := float64(sumSyncNs) / 1e6 / nSteps
	totalCells := bc.gridW * bc.gridH
	mcellsPerSec := (float64(totalCells) * nSteps) / (totalWallMs / 1000.0) / 1e6
	haloKB := float64(sumHaloBytes) / 1024.0 / nSteps

	commRatio := 0.0
	if avgStepMs > 0 {
		commRatio = avgCommMs / avgStepMs
	}

	st := coord.Status()
	return Point{
		Label:         bc.label,
		NodeCount:     bc.nodes,
		Px:            st.Plan.Px,
		Py:            st.Plan.Py,
		GridW:         bc.gridW,
		GridH:         bc.gridH,
		TotalCells:    totalCells,
		Partition:     bc.partition,
		Transport:     bc.transport,
		Precision:     bc.precision,
		OverlapHalo:   bc.overlapHalo,
		BatchSize:     batchSize,
		LatencyMs:     bc.net.LatencyMs,
		Steps:         cfg.Steps,
		TotalWallMs:   totalWallMs,
		AvgStepMs:     avgStepMs,
		P50StepMs:     p50,
		P95StepMs:     p95,
		AvgComputeMs:  avgCompMs,
		AvgCommMs:     avgCommMs,
		AvgSyncMs:     avgSyncMs,
		CommRatio:     commRatio,
		MCellsPerSec:  mcellsPerSec,
		HaloKBPerStep: haloKB,
		Speedup:       1.0,
		Efficiency:    1.0,
		LoadImbalance: sumImbalance / nSteps,
	}, nil
}

func computeScalingMetrics(suite SuiteType, points []Point) {
	if len(points) == 0 {
		return
	}

	switch suite {
	case SuiteWeak:
		baseMs := points[0].AvgStepMs
		baseN := points[0].NodeCount
		for i := range points {
			if points[i].AvgStepMs > 0 {
				// Weak scaling efficiency: T(1) / T(N)
				eff := baseMs / points[i].AvgStepMs
				points[i].Efficiency = eff
				points[i].Speedup = eff * (float64(points[i].NodeCount) / float64(baseN))
			}
		}

	case SuitePartition, SuiteTransport:
		// Compute speedup per series (grouped by partition+transport) relative to smallest N in that series
		baseBySeries := make(map[string]Point)
		for _, p := range points {
			key := fmt.Sprintf("%s|%s", p.Partition, p.Transport)
			if cur, ok := baseBySeries[key]; !ok || p.NodeCount < cur.NodeCount {
				baseBySeries[key] = p
			}
		}
		for i := range points {
			key := fmt.Sprintf("%s|%s", points[i].Partition, points[i].Transport)
			base := baseBySeries[key]
			if points[i].AvgStepMs > 0 {
				sp := base.AvgStepMs / points[i].AvgStepMs
				points[i].Speedup = sp * float64(base.NodeCount)
				points[i].Efficiency = points[i].Speedup / float64(points[i].NodeCount)
			}
		}

	case SuiteLatency:
		baseMs := points[0].AvgStepMs
		for i := range points {
			if points[i].AvgStepMs > 0 {
				points[i].Speedup = baseMs / points[i].AvgStepMs
				points[i].Efficiency = points[i].Speedup
			}
		}

	case SuiteOverlap:
		// Speedup of each overlapped point vs. the blocking point at the exact same latency
		baseByLat := make(map[float64]float64)
		for _, p := range points {
			if !p.OverlapHalo {
				baseByLat[p.LatencyMs] = p.AvgStepMs
			}
		}
		for i := range points {
			base := baseByLat[points[i].LatencyMs]
			if base > 0 && points[i].AvgStepMs > 0 {
				points[i].Speedup = base / points[i].AvgStepMs
				points[i].Efficiency = points[i].Speedup
			}
		}

	case SuitePrecision:
		// Speedup of each point vs. f64 at the same node count N
		baseByN := make(map[int]float64)
		for _, p := range points {
			if p.Precision == physics.PrecisionF64 {
				baseByN[p.NodeCount] = p.AvgStepMs
			}
		}
		for i := range points {
			base := baseByN[points[i].NodeCount]
			if base > 0 && points[i].AvgStepMs > 0 {
				points[i].Speedup = base / points[i].AvgStepMs
				points[i].Efficiency = points[i].Speedup
			}
		}

	default: // SuiteStrong
		base := points[0]
		for _, p := range points {
			if p.NodeCount < base.NodeCount {
				base = p
			}
		}
		for i := range points {
			if points[i].AvgStepMs > 0 {
				sp := (base.AvgStepMs / points[i].AvgStepMs) * float64(base.NodeCount)
				points[i].Speedup = sp
				points[i].Efficiency = sp / float64(points[i].NodeCount)
			}
		}
	}
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Round(p * float64(len(sorted)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
