package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
	"hydromesh/internal/protocol"
)

const (
	StageUV     uint8 = 0
	StageH      uint8 = 1
	StageStatic uint8 = 2
)

// HaloPeer abstracts peer-to-peer halo exchange between neighboring worker nodes.
// Both Simulated (virtual network) and TCP (real sockets) implement this interface.
type HaloPeer interface {
	SendHalo(ctx context.Context, toNode int, pkt protocol.HaloPacket) error
	RecvHalo(ctx context.Context, step uint64, stage uint8, fromDir partition.Dir) (protocol.HaloPacket, error)
}

type haloKey struct {
	step  uint64
	stage uint8
	dir   partition.Dir
}

// HaloInbox buffers incoming halo packets keyed by (step, stage, fromDir),
// handling out-of-order arrivals safely and supporting context cancellation.
type HaloInbox struct {
	mu      sync.Mutex
	packets map[haloKey]protocol.HaloPacket
	waiters map[haloKey]chan protocol.HaloPacket
}

func NewHaloInbox() *HaloInbox {
	return &HaloInbox{
		packets: make(map[haloKey]protocol.HaloPacket),
		waiters: make(map[haloKey]chan protocol.HaloPacket),
	}
}

func (in *HaloInbox) Deliver(pkt protocol.HaloPacket) {
	key := haloKey{step: pkt.Step, stage: pkt.Stage, dir: partition.Dir(pkt.FromDir)}
	in.mu.Lock()
	if ch, ok := in.waiters[key]; ok {
		delete(in.waiters, key)
		in.mu.Unlock()
		ch <- pkt
		return
	}
	in.packets[key] = pkt
	in.mu.Unlock()
}

func (in *HaloInbox) Receive(ctx context.Context, step uint64, stage uint8, fromDir partition.Dir) (protocol.HaloPacket, error) {
	key := haloKey{step: step, stage: stage, dir: fromDir}
	in.mu.Lock()
	if pkt, ok := in.packets[key]; ok {
		delete(in.packets, key)
		in.mu.Unlock()
		return pkt, nil
	}
	ch := make(chan protocol.HaloPacket, 1)
	in.waiters[key] = ch
	in.mu.Unlock()

	select {
	case pkt := <-ch:
		return pkt, nil
	case <-ctx.Done():
		in.mu.Lock()
		delete(in.waiters, key)
		in.mu.Unlock()
		return protocol.HaloPacket{}, ctx.Err()
	}
}

func (in *HaloInbox) Reset() {
	in.mu.Lock()
	in.packets = make(map[haloKey]protocol.HaloPacket)
	in.waiters = make(map[haloKey]chan protocol.HaloPacket)
	in.mu.Unlock()
}

// NodeEngine owns a single subdomain SubGrid and runs the distributed 2D SWE timestep
// with explicit peer-to-peer halo exchange. Shared verbatim by both Simulated and TCP workers.
type NodeEngine struct {
	Domain partition.Subdomain
	Grid   *physics.SubGrid
	Peer   HaloPeer
	rng    *rand.Rand
}

func NewNodeEngine(dom partition.Subdomain, grid *physics.SubGrid, peer HaloPeer) *NodeEngine {
	return &NodeEngine{
		Domain: dom,
		Grid:   grid,
		Peer:   peer,
		rng:    rand.New(rand.NewSource(int64(dom.ID*7919 + 42))),
	}
}

// SyncInitialHalos exchanges static bathymetry/solid masks and initial H across neighbors.
func (e *NodeEngine) SyncInitialHalos(ctx context.Context, syncTag uint64) error {
	e.Grid.ApplyGlobalBoundaryStatic()
	e.Grid.ApplyGlobalBoundaryH()
	e.Grid.ApplyGlobalBoundaryUV()

	if _, _, err := e.exchangeHalo(ctx, syncTag, StageStatic); err != nil {
		return err
	}
	if _, _, err := e.exchangeHalo(ctx, syncTag, StageH); err != nil {
		return err
	}
	e.Grid.ApplyGlobalBoundaryStatic()
	e.Grid.ApplyGlobalBoundaryH()
	return nil
}

// ExecuteStep runs one full distributed timestep:
//  1. Exchange U,V halos (peer-to-peer) + apply global UV boundaries
//  2. Advance water depth H (StepHeight)
//  3. Exchange H halos (peer-to-peer) + apply global H boundaries
//  4. Advance staggered velocities U,V (StepVelocity)
func (e *NodeEngine) ExecuteStep(ctx context.Context, step uint64, params physics.Params, net NetConfig, computeStats bool) (NodeStepMetrics, error) {
	tStart := time.Now()
	var computeNs, commNs, haloBytes int64
	var haloMsgs int

	// Phase 1: Exchange UV halo
	tComm0 := time.Now()
	b1, m1, err := e.exchangeHalo(ctx, step, StageUV)
	if err != nil {
		return NodeStepMetrics{}, fmt.Errorf("node %d step %d UV halo: %w", e.Domain.ID, step, err)
	}
	e.Grid.ApplyGlobalBoundaryUV()
	commNs += time.Since(tComm0).Nanoseconds()
	haloBytes += b1
	haloMsgs += m1

	// Phase 2: StepHeight
	tComp0 := time.Now()
	e.Grid.StepHeight(params)
	computeNs += time.Since(tComp0).Nanoseconds()

	// Phase 3: Exchange H halo
	tComm1 := time.Now()
	b2, m2, err := e.exchangeHalo(ctx, step, StageH)
	if err != nil {
		return NodeStepMetrics{}, fmt.Errorf("node %d step %d H halo: %w", e.Domain.ID, step, err)
	}
	e.Grid.ApplyGlobalBoundaryH()
	commNs += time.Since(tComm1).Nanoseconds()
	haloBytes += b2
	haloMsgs += m2

	// Phase 4: StepVelocity
	tComp1 := time.Now()
	e.Grid.StepVelocity(params)
	computeNs += time.Since(tComp1).Nanoseconds()

	// Optional straggler simulation (emulates a slower heterogeneous node)
	if net.StragglerNode == e.Domain.ID && net.StragglerFactor > 1.0 {
		extra := time.Duration(float64(computeNs) * (net.StragglerFactor - 1.0))
		if extra > 50*time.Millisecond {
			extra = 50 * time.Millisecond
		}
		if extra > 0 {
			tSlow := time.Now()
			select {
			case <-time.After(extra):
			case <-ctx.Done():
				return NodeStepMetrics{}, ctx.Err()
			}
			computeNs += time.Since(tSlow).Nanoseconds()
		}
	}

	var mass, ke float64
	if computeStats {
		mass = e.Grid.TotalMass()
		ke = e.Grid.KineticEnergy()
	}

	return NodeStepMetrics{
		NodeID:        e.Domain.ID,
		ComputeNs:     computeNs,
		CommNs:        commNs,
		TotalNs:       time.Since(tStart).Nanoseconds(),
		HaloBytesSent: haloBytes,
		HaloMsgsSent:  haloMsgs,
		Cells:         e.Grid.W * e.Grid.H,
		Mass:          mass,
		KineticEnergy: ke,
	}, nil
}

// exchangeHalo sends boundary strips to all active neighbors and concurrently receives
// incoming neighbor ghost strips for the specified stage.
func (e *NodeEngine) exchangeHalo(ctx context.Context, step uint64, stage uint8) (bytesSent int64, msgsSent int, err error) {
	// First launch all outbound sends
	var activeDirs [4]bool
	var activeCount int
	for dir := partition.Dir(0); dir < 4; dir++ {
		if e.Domain.Neighbors[dir] >= 0 {
			activeDirs[dir] = true
			activeCount++
		}
	}
	if activeCount == 0 {
		return 0, 0, nil
	}

	// Send to each neighbor (non-blocking or concurrent)
	errCh := make(chan error, activeCount*2)
	var sendWg sync.WaitGroup
	for dir := partition.Dir(0); dir < 4; dir++ {
		if !activeDirs[dir] {
			continue
		}
		nbID := e.Domain.Neighbors[dir]
		pkt := e.packEdge(step, stage, dir)
		bytesSent += int64(18 + len(pkt.Floats)*8 + len(pkt.Bytes))
		msgsSent++
		sendWg.Add(1)
		go func(target int, p protocol.HaloPacket) {
			defer sendWg.Done()
			if sErr := e.Peer.SendHalo(ctx, target, p); sErr != nil {
				errCh <- sErr
			}
		}(nbID, pkt)
	}

	// Receive from all neighbors concurrently
	var recvWg sync.WaitGroup
	received := [4]protocol.HaloPacket{}
	for dir := partition.Dir(0); dir < 4; dir++ {
		if !activeDirs[dir] {
			continue
		}
		recvWg.Add(1)
		go func(d partition.Dir) {
			defer recvWg.Done()
			pkt, rErr := e.Peer.RecvHalo(ctx, step, stage, d)
			if rErr != nil {
				errCh <- rErr
				return
			}
			received[d] = pkt
		}(dir)
	}

	sendWg.Wait()
	recvWg.Wait()
	close(errCh)
	for eErr := range errCh {
		if eErr != nil {
			return bytesSent, msgsSent, eErr
		}
	}

	// Unpack received packets into our ghost cells
	for dir := partition.Dir(0); dir < 4; dir++ {
		if activeDirs[dir] {
			e.unpackEdge(stage, dir, received[dir])
		}
	}

	return bytesSent, msgsSent, nil
}

// packEdge extracts our owned interior border cells facing `dir` to send to the neighbor in `dir`.
// From the neighbor's perspective, this packet arrives from `dir.Opposite()`.
func (e *NodeEngine) packEdge(step uint64, stage uint8, dir partition.Dir) protocol.HaloPacket {
	g := e.Grid
	w, h, s := g.W, g.H, g.Stride
	pkt := protocol.HaloPacket{
		Step:    step,
		Stage:   stage,
		FromDir: uint8(dir.Opposite()),
	}

	edgeLen := h
	if dir == partition.DirNorth || dir == partition.DirSouth {
		edgeLen = w
	}

	switch stage {
	case StageH:
		vals := make([]float64, edgeLen)
		switch dir {
		case partition.DirNorth:
			copy(vals, g.HField[1*s+1:1*s+1+w])
		case partition.DirSouth:
			copy(vals, g.HField[h*s+1:h*s+1+w])
		case partition.DirWest:
			for y := 0; y < h; y++ {
				vals[y] = g.HField[(y+1)*s+1]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				vals[y] = g.HField[(y+1)*s+w]
			}
		}
		pkt.Floats = vals

	case StageUV:
		vals := make([]float64, edgeLen*2)
		switch dir {
		case partition.DirNorth:
			copy(vals[:w], g.U[1*s+1:1*s+1+w])
			copy(vals[w:], g.V[1*s+1:1*s+1+w])
		case partition.DirSouth:
			copy(vals[:w], g.U[h*s+1:h*s+1+w])
			copy(vals[w:], g.V[h*s+1:h*s+1+w])
		case partition.DirWest:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + 1
				vals[y] = g.U[idx]
				vals[h+y] = g.V[idx]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + w
				vals[y] = g.U[idx]
				vals[h+y] = g.V[idx]
			}
		}
		pkt.Floats = vals

	case StageStatic:
		bVals := make([]float64, edgeLen)
		solVals := make([]byte, edgeLen)
		switch dir {
		case partition.DirNorth:
			copy(bVals, g.B[1*s+1:1*s+1+w])
			copy(solVals, g.Solid[1*s+1:1*s+1+w])
		case partition.DirSouth:
			copy(bVals, g.B[h*s+1:h*s+1+w])
			copy(solVals, g.Solid[h*s+1:h*s+1+w])
		case partition.DirWest:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + 1
				bVals[y] = g.B[idx]
				solVals[y] = g.Solid[idx]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + w
				bVals[y] = g.B[idx]
				solVals[y] = g.Solid[idx]
			}
		}
		pkt.Floats = bVals
		pkt.Bytes = solVals
	}

	return pkt
}

// unpackEdge writes a received neighbor border into our ghost ring on side `dir`.
func (e *NodeEngine) unpackEdge(stage uint8, dir partition.Dir, pkt protocol.HaloPacket) {
	g := e.Grid
	w, h, s := g.W, g.H, g.Stride

	switch stage {
	case StageH:
		vals := pkt.Floats
		switch dir {
		case partition.DirNorth:
			copy(g.HField[0*s+1:0*s+1+w], vals)
		case partition.DirSouth:
			copy(g.HField[(h+1)*s+1:(h+1)*s+1+w], vals)
		case partition.DirWest:
			for y := 0; y < h; y++ {
				g.HField[(y+1)*s+0] = vals[y]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				g.HField[(y+1)*s+w+1] = vals[y]
			}
		}

	case StageUV:
		vals := pkt.Floats
		switch dir {
		case partition.DirNorth:
			copy(g.U[0*s+1:0*s+1+w], vals[:w])
			copy(g.V[0*s+1:0*s+1+w], vals[w:])
		case partition.DirSouth:
			copy(g.U[(h+1)*s+1:(h+1)*s+1+w], vals[:w])
			copy(g.V[(h+1)*s+1:(h+1)*s+1+w], vals[w:])
		case partition.DirWest:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + 0
				g.U[idx] = vals[y]
				g.V[idx] = vals[h+y]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + w + 1
				g.U[idx] = vals[y]
				g.V[idx] = vals[h+y]
			}
		}

	case StageStatic:
		bVals := pkt.Floats
		solVals := pkt.Bytes
		switch dir {
		case partition.DirNorth:
			copy(g.B[0*s+1:0*s+1+w], bVals)
			copy(g.Solid[0*s+1:0*s+1+w], solVals)
		case partition.DirSouth:
			copy(g.B[(h+1)*s+1:(h+1)*s+1+w], bVals)
			copy(g.Solid[(h+1)*s+1:(h+1)*s+1+w], solVals)
		case partition.DirWest:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + 0
				g.B[idx] = bVals[y]
				g.Solid[idx] = solVals[y]
			}
		case partition.DirEast:
			for y := 0; y < h; y++ {
				idx := (y+1)*s + w + 1
				g.B[idx] = bVals[y]
				g.Solid[idx] = solVals[y]
			}
		}
	}
}

// ApplySplashGlobal applies a Gaussian splash using global coordinates (gx, gy).
func (e *NodeEngine) ApplySplashGlobal(gx, gy, radius, amplitude float64) {
	lx := gx - float64(e.Domain.Rect.X0) + 1.0
	ly := gy - float64(e.Domain.Rect.Y0) + 1.0
	e.Grid.ApplySplash(lx, ly, radius, amplitude)
}

// PaintObstacleGlobal paints or erases a solid obstacle using global coordinates (gx, gy).
func (e *NodeEngine) PaintObstacleGlobal(gx, gy, radius float64, solidVal uint8) {
	lx := gx - float64(e.Domain.Rect.X0) + 1.0
	ly := gy - float64(e.Domain.Rect.Y0) + 1.0
	e.Grid.PaintObstacle(lx, ly, radius, solidVal)
}

// PackRenderTile returns compact interior float32 height + solid arrays for live visualization.
func (e *NodeEngine) PackRenderTile() ([]float32, []uint8) {
	g := e.Grid
	n := g.W * g.H
	hf := make([]float32, n)
	sol := make([]uint8, n)
	for y := 0; y < g.H; y++ {
		sRow := (y + 1) * g.Stride
		dRow := y * g.W
		for x := 0; x < g.W; x++ {
			idx := sRow + x + 1
			hf[dRow+x] = float32(g.HField[idx] + g.B[idx])
			sol[dRow+x] = g.Solid[idx]
		}
	}
	return hf, sol
}
