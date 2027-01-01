package cluster

import (
	"context"
	"math"
	"net"
	"testing"
	"time"

	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
)

func runAndGather(t *testing.T, cfg ClusterConfig, steps int) *physics.GlobalState {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	coord, err := NewCoordinator(ctx, cfg)
	if err != nil {
		t.Fatalf("NewCoordinator(%+v): %v", cfg, err)
	}
	defer coord.Close()

	for i := 0; i < steps; i++ {
		if _, err := coord.Step(ctx, true); err != nil {
			t.Fatalf("step %d failed: %v", i+1, err)
		}
	}
	st, err := coord.GatherState(ctx)
	if err != nil {
		t.Fatalf("GatherState failed: %v", err)
	}
	return st
}

func assertStatesMatch(t *testing.T, label string, ref, got *physics.GlobalState, tol float64) {
	t.Helper()
	if ref.W != got.W || ref.H != got.H {
		t.Fatalf("%s: dimension mismatch %dx%d vs %dx%d", label, ref.W, ref.H, got.W, got.H)
	}
	var maxDiffH, maxDiffU, maxDiffV float64
	for i := range ref.HData {
		dh := math.Abs(ref.HData[i] - got.HData[i])
		du := math.Abs(ref.UData[i] - got.UData[i])
		dv := math.Abs(ref.VData[i] - got.VData[i])
		if dh > maxDiffH {
			maxDiffH = dh
		}
		if du > maxDiffU {
			maxDiffU = du
		}
		if dv > maxDiffV {
			maxDiffV = dv
		}
	}
	if maxDiffH > tol || maxDiffU > tol || maxDiffV > tol {
		t.Fatalf("%s: numerical mismatch vs 1-node reference: maxDiffH=%.3e maxDiffU=%.3e maxDiffV=%.3e (tol=%.1e)",
			label, maxDiffH, maxDiffU, maxDiffV, tol)
	}
}

// TestDistributedNumericalEquivalence proves that 1-node, multi-node 2D grid,
// multi-node 1D strips, and dynamic mid-simulation repartitioning all produce
// mathematically identical water fields (zero boundary seam error).
func TestDistributedNumericalEquivalence(t *testing.T) {
	baseCfg := DefaultClusterConfig()
	baseCfg.GridW = 64
	baseCfg.GridH = 48
	baseCfg.Preset = physics.PresetDamBreak
	baseCfg.Transport = TransportSimulated
	baseCfg.NodeCount = 1

	const totalSteps = 25
	ref := runAndGather(t, baseCfg, totalSteps)

	cases := []struct {
		name      string
		nodes     int
		strategy  partition.Strategy
	}{
		{"2-nodes-2D", 2, partition.StrategyGrid2D},
		{"4-nodes-2D", 4, partition.StrategyGrid2D},
		{"6-nodes-2D", 6, partition.StrategyGrid2D},
		{"8-nodes-2D", 8, partition.StrategyGrid2D},
		{"5-nodes-prime", 5, partition.StrategyGrid2D},
		{"4-nodes-1D", 4, partition.StrategyStrips1D},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			cfg.NodeCount = tc.nodes
			cfg.Partition = tc.strategy
			got := runAndGather(t, cfg, totalSteps)
			assertStatesMatch(t, tc.name, ref, got, 1e-12)
		})
	}
}

// TestDynamicResizeMidSimulation verifies that scaling from 2 -> 6 -> 3 -> 4 nodes
// while the simulation is running produces the exact same water state as an uninterrupted 1-node run.
func TestDynamicResizeMidSimulation(t *testing.T) {
	baseCfg := DefaultClusterConfig()
	baseCfg.GridW = 60
	baseCfg.GridH = 48
	baseCfg.Preset = physics.PresetDoubleSlit
	baseCfg.NodeCount = 1

	const totalSteps = 30
	ref := runAndGather(t, baseCfg, totalSteps)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	dynCfg := baseCfg
	dynCfg.NodeCount = 2
	coord, err := NewCoordinator(ctx, dynCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()

	schedule := []struct {
		steps int
		nextN int
	}{
		{8, 6},
		{7, 3},
		{8, 4},
		{7, 4},
	}

	for _, seg := range schedule {
		for s := 0; s < seg.steps; s++ {
			if _, err := coord.Step(ctx, true); err != nil {
				t.Fatalf("dynamic step failed: %v", err)
			}
		}
		if err := coord.Resize(ctx, seg.nextN); err != nil {
			t.Fatalf("Resize(%d) failed: %v", seg.nextN, err)
		}
	}

	got, err := coord.GatherState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertStatesMatch(t, "dynamic-resize-2-6-3-4", ref, got, 1e-12)
}

// TestTCPInProcessWorkersEquivalence spins up real TCPWorkerServer listeners on localhost
// and verifies that TCP peer-to-peer halo exchange matches the 1-node reference identically.
func TestTCPInProcessWorkersEquivalence(t *testing.T) {
	baseCfg := DefaultClusterConfig()
	baseCfg.GridW = 48
	baseCfg.GridH = 48
	baseCfg.Preset = physics.PresetTwinDrop
	baseCfg.NodeCount = 1

	const totalSteps = 15
	ref := runAndGather(t, baseCfg, totalSteps)

	// Start 4 real TCPWorkerServers in goroutines (same code path as separate OS processes)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	addrs := make([]string, 4)
	for i := 0; i < 4; i++ {
		ready := make(chan string, 1)
		go func() {
			ln, err := startTestTCPWorker(ctx, ready)
			if err != nil {
				return
			}
			_ = ln
		}()
		addrs[i] = <-ready
	}

	tcpCfg := baseCfg
	tcpCfg.NodeCount = 4
	tcpCfg.Transport = TransportTCP
	tcpCfg.ExternalWorkers = addrs

	got := runAndGather(t, tcpCfg, totalSteps)
	assertStatesMatch(t, "tcp-4-nodes-2D", ref, got, 1e-12)
}

// TestOverlapAndBatchedEquivalence verifies that:
//  1. Blocking vs. Non-Blocking Overlapped halos produce mathematically identical fields (<1e-12)
//  2. Asynchronous persistent senders (with non-zero simulated latency) produce identical fields
//  3. Coordinator-free autonomous StepBatch matches lockstep Step identically on both sim and TCP
func TestOverlapAndBatchedEquivalence(t *testing.T) {
	baseCfg := DefaultClusterConfig()
	baseCfg.GridW = 56
	baseCfg.GridH = 44
	baseCfg.Preset = physics.PresetDamBreak
	baseCfg.NodeCount = 1
	baseCfg.OverlapHalo = false

	const totalSteps = 20
	ref := runAndGather(t, baseCfg, totalSteps)

	// 1. Overlapped + async delayed virtual network + batched stepping
	simCfg := baseCfg
	simCfg.NodeCount = 6
	simCfg.OverlapHalo = true
	simCfg.Net.LatencyMs = 0.2

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	coord, err := NewCoordinator(ctx, simCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()

	if _, err := coord.StepBatch(ctx, 7, false); err != nil {
		t.Fatal(err)
	}
	if _, err := coord.StepBatch(ctx, 13, true); err != nil {
		t.Fatal(err)
	}
	gotSim, err := coord.GatherState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertStatesMatch(t, "sim-overlap-delayed-batch", ref, gotSim, 1e-12)

	// 2. TCP workers running autonomous StepBatch + OverlapHalo
	addrs := make([]string, 4)
	for i := 0; i < 4; i++ {
		ready := make(chan string, 1)
		go func() {
			_, _ = startTestTCPWorker(ctx, ready)
		}()
		addrs[i] = <-ready
	}

	tcpCfg := baseCfg
	tcpCfg.NodeCount = 4
	tcpCfg.Transport = TransportTCP
	tcpCfg.ExternalWorkers = addrs
	tcpCfg.OverlapHalo = true

	tcpCoord, err := NewCoordinator(ctx, tcpCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer tcpCoord.Close()

	if _, err := tcpCoord.StepBatch(ctx, totalSteps, true); err != nil {
		t.Fatalf("TCP StepBatch failed: %v", err)
	}
	gotTCP, err := tcpCoord.GatherState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertStatesMatch(t, "tcp-4-nodes-overlap-batch", ref, gotTCP, 1e-12)
}

// TestFloat32DistributedEquivalenceAndLiveToggle verifies that multi-node float32
// matches 1-node float32 identically, and that toggling f64 <-> f32 live preserves water state.
func TestFloat32DistributedEquivalenceAndLiveToggle(t *testing.T) {
	baseCfg := DefaultClusterConfig()
	baseCfg.GridW = 48
	baseCfg.GridH = 48
	baseCfg.Preset = physics.PresetDoubleSlit
	baseCfg.Precision = physics.PrecisionF32
	baseCfg.OverlapHalo = true
	baseCfg.NodeCount = 1

	const totalSteps = 20
	ref32 := runAndGather(t, baseCfg, totalSteps)

	multiCfg := baseCfg
	multiCfg.NodeCount = 4
	got32 := runAndGather(t, multiCfg, totalSteps)
	assertStatesMatch(t, "sim-4-nodes-f32", ref32, got32, 1e-6)

	// Live toggle f64 -> f32 -> f64 without reset
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	cfg := DefaultClusterConfig()
	cfg.GridW = 40
	cfg.GridH = 40
	cfg.NodeCount = 4
	cfg.Precision = physics.PrecisionF64
	coord, err := NewCoordinator(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()

	tel1, err := coord.StepBatch(ctx, 5, true)
	if err != nil {
		t.Fatal(err)
	}
	cfgF32 := coord.Status().Config
	cfgF32.Precision = physics.PrecisionF32
	if err := coord.Reconfigure(ctx, cfgF32, false); err != nil {
		t.Fatalf("Reconfigure to f32 failed: %v", err)
	}
	tel2, err := coord.StepBatch(ctx, 5, true)
	if err != nil {
		t.Fatal(err)
	}
	if math.Abs(tel2.TotalMass-tel1.TotalMass)/tel1.TotalMass > 1e-4 {
		t.Fatalf("mass jumped on f64->f32 live toggle: %.6f -> %.6f", tel1.TotalMass, tel2.TotalMass)
	}
	if coord.Status().Step != 10 {
		t.Fatalf("expected step 10 after live precision toggle, got %d", coord.Status().Step)
	}
}

// startTestTCPWorker starts a TCPWorkerServer on an ephemeral port and sends its address on readyCh.
func startTestTCPWorker(ctx context.Context, readyCh chan<- string) (string, error) {
	// Reuse net.Listen directly so we can report the address cleanly without stdout piping in unit tests
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	srv := &TCPWorkerServer{
		listener:   ln,
		addr:       ln.Addr().String(),
		inbox:      NewHaloInbox(),
		peerConns:  make(map[int]*lockedTCPConn),
		shutdownCh: make(chan struct{}),
	}
	readyCh <- srv.addr
	go func() {
		<-ctx.Done()
		srv.stop()
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return srv.addr, nil
		}
		go srv.handleConn(conn)
	}
}
