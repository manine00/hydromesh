package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"

	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
)

// StatusSnapshot is a JSON-serializable overview of the live cluster state.
type StatusSnapshot struct {
	Config        ClusterConfig   `json:"config"`
	Plan          *partition.Plan `json:"plan"`
	NodeAddresses []string        `json:"nodeAddresses"`
	Step          uint64          `json:"step"`
	LastTelemetry *StepTelemetry  `json:"lastTelemetry,omitempty"`
	History       []StepTelemetry `json:"history"`
	Repartitions  int             `json:"repartitions"`
}

// Coordinator manages the distributed simulation cluster, supporting dynamic node
// resizing, live strategy/transport switching with state migration, interactive edits,
// and fine-grained telemetry collection.
type Coordinator struct {
	mu           sync.Mutex
	cfg          ClusterConfig
	plan         *partition.Plan
	backend      Backend
	step         uint64
	repartitions int
	history      []StepTelemetry
	maxHistory   int
}

// NewCoordinator initializes a new distributed cluster with the given configuration.
func NewCoordinator(ctx context.Context, cfg ClusterConfig) (*Coordinator, error) {
	c := &Coordinator{
		cfg:        cfg,
		maxHistory: 180,
		history:    make([]StepTelemetry, 0, 180),
	}
	st := physics.BuildPreset(cfg.Preset, cfg.GridW, cfg.GridH)
	if err := c.initWithStateLocked(ctx, cfg, st); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Coordinator) initWithStateLocked(ctx context.Context, cfg ClusterConfig, st *physics.GlobalState) error {
	cfg.Precision = physics.NormalizePrecision(cfg.Precision)
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1
	}
	plan, err := partition.Build(cfg.GridW, cfg.GridH, cfg.NodeCount, cfg.Partition)
	if err != nil {
		return err
	}

	// Reuse existing backend if transport mode is unchanged (so TCP workers stay warm on resize!)
	if c.backend == nil || c.backend.Mode() != cfg.Transport {
		if c.backend != nil {
			_ = c.backend.Close()
		}
		switch cfg.Transport {
		case TransportTCP:
			c.backend = NewTCPTransport(cfg.WorkerBinary, cfg.ExternalWorkers)
		default:
			cfg.Transport = TransportSimulated
			c.backend = NewSimTransport()
		}
	}

	grids := plan.ScatterWithPrecision(st, cfg.Precision)
	if err := c.backend.Init(ctx, plan, grids, cfg.Net); err != nil {
		return err
	}
	c.cfg = cfg
	c.plan = plan
	return nil
}

// Step advances the entire distributed simulation by 1 timestep and records cluster telemetry.
func (c *Coordinator) Step(ctx context.Context, computeStats bool) (StepTelemetry, error) {
	return c.StepBatch(ctx, 1, computeStats)
}

// StepBatch advances the distributed simulation by `count` autonomous timesteps in a single
// coordinator dispatch, returning telemetry normalized per timestep.
func (c *Coordinator) StepBatch(ctx context.Context, count int, computeStats bool) (StepTelemetry, error) {
	if count <= 0 {
		count = 1
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	startStep := c.step + 1
	t0 := time.Now()
	nodeMetrics, err := c.backend.StepBatch(ctx, startStep, count, c.cfg.Params, c.cfg.Net, c.cfg.OverlapHalo, computeStats)
	wallNs := time.Since(t0).Nanoseconds()
	if err != nil {
		return StepTelemetry{}, err
	}
	c.step += uint64(count)

	// Normalize aggregate batch metrics to per-step averages so HUD & benchmarks remain directly comparable.
	perStepNodes := nodeMetrics
	if count > 1 {
		perStepNodes = make([]NodeStepMetrics, len(nodeMetrics))
		div := int64(count)
		for i, m := range nodeMetrics {
			m.ComputeNs /= div
			m.CommNs /= div
			m.TotalNs /= div
			m.HaloBytesSent /= div
			m.HaloMsgsSent /= count
			perStepNodes[i] = m
		}
		wallNs /= div
	}

	tel := aggregateTelemetry(c.step, wallNs, c.cfg.GridW*c.cfg.GridH, perStepNodes)
	if len(c.history) >= c.maxHistory {
		copy(c.history, c.history[1:])
		c.history[len(c.history)-1] = tel
	} else {
		c.history = append(c.history, tel)
	}
	return tel, nil
}

// Resize dynamically changes the number of worker nodes (N) mid-simulation,
// migrating the live water height/velocity/obstacle state seamlessly into the new partition.
func (c *Coordinator) Resize(ctx context.Context, newNodeCount int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if newNodeCount < 1 {
		return fmt.Errorf("nodeCount must be >= 1")
	}
	if newNodeCount == c.cfg.NodeCount {
		return nil
	}

	st, err := c.backend.GatherState(ctx)
	if err != nil {
		return fmt.Errorf("gather state before resize: %w", err)
	}
	nextCfg := c.cfg
	nextCfg.NodeCount = newNodeCount
	if nextCfg.Net.StragglerNode >= newNodeCount {
		nextCfg.Net.StragglerNode = -1
	}
	if err := c.initWithStateLocked(ctx, nextCfg, st); err != nil {
		return err
	}
	c.repartitions++
	return nil
}

// Reconfigure updates node count, partition strategy, and/or transport mode live while preserving water state
// (unless grid dimensions changed, in which case it resets to the preset).
func (c *Coordinator) Reconfigure(ctx context.Context, next ClusterConfig, resetState bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if next.GridW <= 0 {
		next.GridW = c.cfg.GridW
	}
	if next.GridH <= 0 {
		next.GridH = c.cfg.GridH
	}
	if next.NodeCount <= 0 {
		next.NodeCount = c.cfg.NodeCount
	}
	if next.Partition == "" {
		next.Partition = c.cfg.Partition
	}
	if next.Transport == "" {
		next.Transport = c.cfg.Transport
	}
	if next.Preset == "" {
		next.Preset = c.cfg.Preset
	}
	if next.Precision == "" {
		next.Precision = c.cfg.Precision
	}
	next.Precision = physics.NormalizePrecision(next.Precision)
	if next.BatchSize <= 0 {
		next.BatchSize = c.cfg.BatchSize
	}
	if next.Params.Dt <= 0 {
		next.Params = c.cfg.Params
	}
	if next.WorkerBinary == "" {
		next.WorkerBinary = c.cfg.WorkerBinary
	}
	if len(next.ExternalWorkers) == 0 {
		next.ExternalWorkers = c.cfg.ExternalWorkers
	}

	gridChanged := next.GridW != c.cfg.GridW || next.GridH != c.cfg.GridH
	topologyChanged := next.NodeCount != c.cfg.NodeCount ||
		next.Partition != c.cfg.Partition ||
		next.Transport != c.cfg.Transport ||
		next.Precision != c.cfg.Precision

	// Fast path: only physics/net/overlap/batch options changed — no repartition needed!
	if !resetState && !gridChanged && !topologyChanged {
		c.cfg.Params = next.Params
		c.cfg.Net = next.Net
		c.cfg.OverlapHalo = next.OverlapHalo
		c.cfg.BatchSize = next.BatchSize
		return nil
	}

	var st *physics.GlobalState
	var err error
	if resetState || gridChanged {
		st = physics.BuildPreset(next.Preset, next.GridW, next.GridH)
		c.step = 0
		c.history = c.history[:0]
	} else {
		st, err = c.backend.GatherState(ctx)
		if err != nil {
			return fmt.Errorf("gather state before reconfigure: %w", err)
		}
		c.repartitions++
	}

	return c.initWithStateLocked(ctx, next, st)
}

// UpdateNet updates simulated network conditions (latency, jitter, bandwidth, straggler) live.
func (c *Coordinator) UpdateNet(net NetConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg.Net = net
}

// UpdateParams updates physics solver parameters live.
func (c *Coordinator) UpdateParams(p physics.Params) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cfg.Params = p
}

// Reset restores the simulation to a named preset.
func (c *Coordinator) Reset(ctx context.Context, preset physics.PresetName) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next := c.cfg
	if preset != "" {
		next.Preset = preset
	}
	st := physics.BuildPreset(next.Preset, next.GridW, next.GridH)
	c.step = 0
	c.history = c.history[:0]
	return c.initWithStateLocked(ctx, next, st)
}

// ApplySplash injects a Gaussian splash across all overlapping worker subdomains.
func (c *Coordinator) ApplySplash(ctx context.Context, gx, gy, radius, amplitude float64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.backend.ApplySplash(ctx, gx, gy, radius, amplitude)
}

// PaintObstacle paints or erases solid walls across all overlapping worker subdomains.
func (c *Coordinator) PaintObstacle(ctx context.Context, gx, gy, radius float64, solid uint8) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.backend.PaintObstacle(ctx, gx, gy, radius, solid)
}

// GatherState gathers full float64 state from all nodes.
func (c *Coordinator) GatherState(ctx context.Context) (*physics.GlobalState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.backend.GatherState(ctx)
}

// GatherRender gathers compact float32 surface height and solid mask for real-time rendering.
func (c *Coordinator) GatherRender(ctx context.Context) (eta []float32, solid []uint8, w, h int, step uint64, plan *partition.Plan, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	eta, solid, err = c.backend.GatherRender(ctx)
	return eta, solid, c.cfg.GridW, c.cfg.GridH, c.step, c.plan, err
}

// Status returns a snapshot of the cluster config, topology, and telemetry history.
func (c *Coordinator) Status() StatusSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	hist := make([]StepTelemetry, len(c.history))
	copy(hist, c.history)
	var last *StepTelemetry
	if len(hist) > 0 {
		l := hist[len(hist)-1]
		last = &l
	}
	return StatusSnapshot{
		Config:        c.cfg,
		Plan:          c.plan,
		NodeAddresses: c.backend.NodeAddresses(),
		Step:          c.step,
		LastTelemetry: last,
		History:       hist,
		Repartitions:  c.repartitions,
	}
}

// Close shuts down the active transport and any spawned worker processes.
func (c *Coordinator) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.backend != nil {
		return c.backend.Close()
	}
	return nil
}

func aggregateTelemetry(step uint64, wallNs int64, totalCells int, nodes []NodeStepMetrics) StepTelemetry {
	n := len(nodes)
	var sumComp, maxComp, sumComm, maxComm, sumBytes int64
	var sumMass, sumKE float64

	for _, m := range nodes {
		sumComp += m.ComputeNs
		if m.ComputeNs > maxComp {
			maxComp = m.ComputeNs
		}
		sumComm += m.CommNs
		if m.CommNs > maxComm {
			maxComm = m.CommNs
		}
		sumBytes += m.HaloBytesSent
		sumMass += m.Mass
		sumKE += m.KineticEnergy
	}

	var avgComp, avgComm int64
	if n > 0 {
		avgComp = sumComp / int64(n)
		avgComm = sumComm / int64(n)
	}
	syncOverhead := wallNs - (avgComp + avgComm)
	if syncOverhead < 0 {
		syncOverhead = 0
	}
	var cellsPerSec float64
	if wallNs > 0 {
		cellsPerSec = float64(totalCells) / (float64(wallNs) / 1e9)
	}
	imbalance := 1.0
	if avgComp > 0 {
		imbalance = float64(maxComp) / float64(avgComp)
	}

	return StepTelemetry{
		Step:           step,
		WallNs:         wallNs,
		AvgComputeNs:   avgComp,
		MaxComputeNs:   maxComp,
		AvgCommNs:      avgComm,
		MaxCommNs:      maxComm,
		SyncOverheadNs: syncOverhead,
		TotalHaloBytes: sumBytes,
		TotalMass:      sumMass,
		KineticEnergy:  sumKE,
		CellsPerSec:    cellsPerSec,
		LoadImbalance:  imbalance,
		Nodes:          nodes,
	}
}
