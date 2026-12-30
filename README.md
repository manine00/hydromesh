# HydroMesh — Distributed & Parallelized 2D Water Physics Simulator

HydroMesh is a zero-dependency Go distributed 2D Shallow Water Equations (SWE) simulator built to explore **dynamic domain decomposition, simulated & real multi-process node clusters, peer-to-peer halo exchange, and strong/weak scaling benchmarks**.

## Features

- **2D Shallow Water Equations (Arakawa C-Grid Finite-Volume Solver)**:
  - Exact discrete mass conservation ($\sum h_{i,j}$ invariant to machine precision), solid obstacles/walls, sloping bathymetry, and interactive presets (`dambreak`, `ripple`, `doubleslit`, `twindrop`, `coastal`).
  - Mathematically identical output between 1 node, $N$-node 2D Cartesian grids, $N$-node 1D row strips, and real multi-process TCP workers.
- **Dynamic Node Scaling & Live State Migration**:
  - Dynamically change the worker node count $N$ (1..16+) mid-simulation without restarting. The coordinator gathers subdomains, recomputes the optimal $P_x \times P_y$ decomposition, and migrates the live water state seamlessly.
- **Pluggable Transports**:
  - **Simulated Virtual Network (`sim`)**: Isolated goroutine workers communicating peer-to-peer over a configurable virtual network with **latency, jitter, bandwidth caps, and straggler-node slowdown**.
  - **Real Multi-Process / Remote TCP (`tcp`)**: Spawns independent `hydromesh worker` OS processes (or connects to pre-started remote workers via `--workers host:port,...`) exchanging binary halo frames directly peer-to-peer over `TCP_NODELAY` sockets.
- **CLI & Browser Benchmark Suite**:
  - Strong scaling, Weak scaling, 2D-vs-1D partitioning, Network latency sensitivity, and Simulated-vs-TCP transport comparisons.
  - Exports ASCII summary tables, CSV, JSON, and standalone interactive HTML reports.
- **Embedded Live Web Dashboard**:
  - Real-time shaded water renderer, interactive splash & wall brush, node partition borders & load heatmap, live Compute/Comm/Sync telemetry charts, and an interactive Benchmark Lab tab.

## Quick Start

### Build
```bash
go build -o hydromesh ./cmd/hydromesh
```

### Run Unit & Equivalence Tests
```bash
go test -v ./...
```

### Launch Live Web Dashboard
```bash
./hydromesh serve --nodes 4 --grid 256x256 --transport sim --listen 127.0.0.1:8080
```
Open `http://127.0.0.1:8080` in your browser.

### Run Distributed Multi-Process TCP Mode (Auto-Spawned or Remote Workers)
```bash
# Auto-spawn 4 local OS worker processes:
./hydromesh serve --nodes 4 --grid 256x256 --transport tcp --listen 127.0.0.1:8080

# Or start external worker nodes manually on any ports/machines:
./hydromesh worker --listen :9101
./hydromesh worker --listen :9102
./hydromesh serve --nodes 2 --transport tcp --workers 127.0.0.1:9101,127.0.0.1:9102
```

### Run CLI Benchmarks
```bash
# Strong scaling benchmark with HTML + CSV + JSON export
./hydromesh bench --suite strong --nodes 1,2,4,6,8 --grid 512x512 --steps 60 --html strong.html --csv strong.csv

# Weak scaling (fixed 192x192 cells per node)
./hydromesh bench --suite weak --nodes 1,2,4,8 --grid 192x192 --steps 50

# Compare 2D Grid vs 1D Row Strips halo overhead
./hydromesh bench --suite partition --nodes 1,2,4,8 --grid 512x512 --latency 0.5

# Sweep simulated network latency (compute-bound -> comm-bound transition)
./hydromesh bench --suite latency --nodes 4 --grid 384x384 --latencies 0,0.25,0.5,1,2,4

# Compare Simulated in-process vs Real TCP OS processes
./hydromesh bench --suite transport --nodes 1,2,4 --grid 384x384
```
