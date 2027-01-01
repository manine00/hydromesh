package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"hydromesh/internal/bench"
	"hydromesh/internal/cluster"
	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
	"hydromesh/internal/web"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(0)
	}

	sub := os.Args[1]
	args := os.Args[2:]

	var err error
	switch sub {
	case "serve":
		err = runServe(args)
	case "bench":
		err = runBench(args)
	case "worker":
		err = runWorker(args)
	case "-h", "--help", "help":
		printUsage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n\n", sub)
		printUsage()
		os.Exit(1)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`HydroMesh — Distributed & Parallelized 2D Water Physics Simulator

Usage:
  hydromesh serve  [flags]   Start coordinator + live interactive web dashboard
  hydromesh bench  [flags]   Run CLI scaling & communication benchmarks
  hydromesh worker [flags]   Start a standalone TCP worker node process

Examples:
  hydromesh serve --nodes 4 --grid 256x256 --transport sim --listen 127.0.0.1:8080
  hydromesh serve --nodes 4 --transport tcp --workers 127.0.0.1:9101,127.0.0.1:9102
  hydromesh bench --suite strong --nodes 1,2,4,6,8 --grid 512x512 --steps 60 --html report.html
  hydromesh bench --suite partition --nodes 1,2,4,8 --grid 512x512
  hydromesh bench --suite transport --nodes 1,2,4 --grid 384x384
  hydromesh worker --listen :9101`)
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:8080", "HTTP listen address")
	gridStr := fs.String("grid", "256x256", "Global grid size WxH")
	nodes := fs.Int("nodes", 4, "Initial number of worker nodes")
	partStr := fs.String("partition", "2d", "Partitioning strategy: 2d | 1d")
	transStr := fs.String("transport", "sim", "Node transport mode: sim | tcp")
	presetStr := fs.String("preset", "dambreak", "Initial water preset: dambreak | ripple | doubleslit | twindrop | coastal")
	precStr := fs.String("precision", "f64", "Floating-point precision: f64 | f32")
	overlap := fs.Bool("overlap", true, "Overlap interior physics compute with non-blocking halo exchange")
	latency := fs.Float64("latency", 0, "Simulated one-way network latency in ms")
	workersStr := fs.String("workers", "", "Comma-separated external TCP worker addresses (host:port)")
	_ = fs.Parse(args)

	gw, gh, err := parseGrid(*gridStr)
	if err != nil {
		return err
	}
	exePath, _ := os.Executable()
	extWorkers := splitNonEmpty(*workersStr)

	cfg := cluster.DefaultClusterConfig()
	cfg.GridW = gw
	cfg.GridH = gh
	cfg.NodeCount = *nodes
	cfg.Partition = partition.Strategy(*partStr)
	cfg.Transport = cluster.TransportMode(*transStr)
	cfg.Preset = physics.PresetName(*presetStr)
	cfg.Precision = physics.NormalizePrecision(physics.Precision(*precStr))
	cfg.OverlapHalo = *overlap
	cfg.Net.LatencyMs = *latency
	cfg.WorkerBinary = exePath
	cfg.ExternalWorkers = extWorkers

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	coord, err := cluster.NewCoordinator(ctx, cfg)
	if err != nil {
		return err
	}
	defer coord.Close()

	srv := web.NewServer(coord, exePath, extWorkers)
	srv.StartLoop(ctx)
	defer srv.Close()

	return srv.ListenAndServe(*listen)
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	suiteStr := fs.String("suite", "strong", "Benchmark suite: strong | weak | partition | latency | transport | overlap | precision")
	gridStr := fs.String("grid", "512x512", "Grid size WxH (base per-node grid for weak scaling)")
	nodesStr := fs.String("nodes", "1,2,4,6,8", "Comma-separated node counts")
	latStr := fs.String("latencies", "0,0.25,0.5,1,2,4", "Comma-separated simulated latencies (ms) for latency/overlap suites")
	steps := fs.Int("steps", 60, "Measured timesteps per configuration")
	warmup := fs.Int("warmup", 8, "Warmup timesteps per configuration")
	partStr := fs.String("partition", "2d", "Partitioning strategy: 2d | 1d")
	transStr := fs.String("transport", "sim", "Transport mode: sim | tcp")
	presetStr := fs.String("preset", "dambreak", "Initial scenario preset")
	precStr := fs.String("precision", "f64", "Floating-point precision: f64 | f32")
	overlap := fs.Bool("overlap", true, "Overlap interior physics compute with non-blocking halo exchange")
	batchSize := fs.Int("batch", 1, "Autonomous steps per coordinator RPC (1 = lockstep, >1 = coordinator-free batch)")
	latency := fs.Float64("latency", 0, "Base simulated network latency in ms")
	workersStr := fs.String("workers", "", "Optional comma-separated external TCP worker addresses")
	jsonOut := fs.String("json", "", "Write JSON report to path")
	csvOut := fs.String("csv", "", "Write CSV report to path")
	htmlOut := fs.String("html", "", "Write interactive HTML report to path")
	_ = fs.Parse(args)

	gw, gh, err := parseGrid(*gridStr)
	if err != nil {
		return err
	}
	nodeCounts, err := parseInts(*nodesStr)
	if err != nil {
		return fmt.Errorf("parse --nodes: %w", err)
	}
	latencies, err := parseFloats(*latStr)
	if err != nil {
		return fmt.Errorf("parse --latencies: %w", err)
	}
	exePath, _ := os.Executable()

	cfg := bench.Config{
		Suite:           bench.SuiteType(*suiteStr),
		GridW:           gw,
		GridH:           gh,
		Steps:           *steps,
		WarmupSteps:     *warmup,
		NodeCounts:      nodeCounts,
		LatenciesMs:     latencies,
		Partition:       partition.Strategy(*partStr),
		Transport:       cluster.TransportMode(*transStr),
		Preset:          physics.PresetName(*presetStr),
		Precision:       physics.NormalizePrecision(physics.Precision(*precStr)),
		OverlapHalo:     *overlap,
		BatchSize:       *batchSize,
		Net:             cluster.NetConfig{LatencyMs: *latency, StragglerNode: -1, StragglerFactor: 1.0},
		WorkerBinary:    exePath,
		ExternalWorkers: splitNonEmpty(*workersStr),
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	fmt.Printf("Running HydroMesh %q benchmark suite...\n", cfg.Suite)
	rep, err := bench.Run(ctx, cfg, func(done, total int, pt bench.Point) {
		fmt.Printf("  [%d/%d] %-18s -> %.3f ms/step | %.2f MCells/s | Halo: %.1f KB/step\n",
			done, total, pt.Label, pt.AvgStepMs, pt.MCellsPerSec, pt.HaloKBPerStep)
	})
	if err != nil {
		return err
	}

	fmt.Print(bench.FormatASCII(rep))

	if *jsonOut != "" {
		if err := bench.WriteJSON(*jsonOut, rep); err != nil {
			return err
		}
		fmt.Printf("Saved JSON report: %s\n", *jsonOut)
	}
	if *csvOut != "" {
		if err := bench.WriteCSV(*csvOut, rep); err != nil {
			return err
		}
		fmt.Printf("Saved CSV report: %s\n", *csvOut)
	}
	if *htmlOut != "" {
		if err := bench.WriteHTML(*htmlOut, rep); err != nil {
			return err
		}
		fmt.Printf("Saved HTML report: %s\n", *htmlOut)
	}
	return nil
}

func runWorker(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	listen := fs.String("listen", "127.0.0.1:0", "TCP listen address (use :0 for ephemeral port)")
	_ = fs.Parse(args)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	return cluster.RunTCPWorkerServer(ctx, *listen, true)
}

func parseGrid(s string) (int, int, error) {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(s)), "x")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid grid %q (expected WxH, e.g. 256x256)", s)
	}
	w, err := strconv.Atoi(parts[0])
	if err != nil || w < 4 {
		return 0, 0, fmt.Errorf("invalid grid width %q", parts[0])
	}
	h, err := strconv.Atoi(parts[1])
	if err != nil || h < 4 {
		return 0, 0, fmt.Errorf("invalid grid height %q", parts[1])
	}
	return w, h, nil
}

func parseInts(s string) ([]int, error) {
	raw := splitNonEmpty(s)
	out := make([]int, 0, len(raw))
	for _, r := range raw {
		v, err := strconv.Atoi(r)
		if err != nil || v < 1 {
			return nil, fmt.Errorf("invalid integer %q", r)
		}
		out = append(out, v)
	}
	return out, nil
}

func parseFloats(s string) ([]float64, error) {
	raw := splitNonEmpty(s)
	out := make([]float64, 0, len(raw))
	for _, r := range raw {
		v, err := strconv.ParseFloat(r, 64)
		if err != nil || v < 0 {
			return nil, fmt.Errorf("invalid float %q", r)
		}
		out = append(out, v)
	}
	return out, nil
}

func splitNonEmpty(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
