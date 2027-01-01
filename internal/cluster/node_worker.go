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

// syncFastPeer is optionally implemented by in-process transports when simulated
// link latency/jitter/bandwidth cap are zero, letting sends run inline in ~100 ns
// without waking an extra sender goroutine.
type syncFastPeer interface {
	IsSyncFast() bool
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

type haloSendJob struct {
	ctx    context.Context
	toNode int
	pkt    protocol.HaloPacket
}

// NodeEngine owns a single subdomain SubGrid and runs the distributed 2D SWE timestep
// with explicit peer-to-peer halo exchange. Shared verbatim by both Simulated and TCP workers.
type NodeEngine struct {
	Domain partition.Subdomain
	Grid   *physics.SubGrid
	Peer   HaloPeer
	rng    *rand.Rand

	activeDirs  [4]bool
	activeCount int
	fastPeer    syncFastPeer

	// Persistent per-direction sender goroutines (eliminates per-step goroutine fan-out
	// while allowing true non-blocking overlap of network I/O & latency with interior compute).
	sendCh   [4]chan haloSendJob
	sendDone [4]chan error
	stopCh   chan struct{}
	sendWg   sync.WaitGroup
	closeMu  sync.Mutex
	closed   bool
}

func NewNodeEngine(dom partition.Subdomain, grid *physics.SubGrid, peer HaloPeer) *NodeEngine {
	e := &NodeEngine{
		Domain: dom,
		Grid:   grid,
		Peer:   peer,
		rng:    rand.New(rand.NewSource(int64(dom.ID*7919 + 42))),
		stopCh: make(chan struct{}),
	}
	if fp, ok := peer.(syncFastPeer); ok {
		e.fastPeer = fp
	}
	for dir := partition.Dir(0); dir < 4; dir++ {
		if dom.Neighbors[dir] >= 0 {
			e.activeDirs[dir] = true
			e.activeCount++
			ch := make(chan haloSendJob, 2)
			done := make(chan error, 2)
			e.sendCh[dir] = ch
			e.sendDone[dir] = done
			e.sendWg.Add(1)
			go e.senderLoop(ch, done)
		}
	}
	return e
}

func (e *NodeEngine) senderLoop(ch <-chan haloSendJob, done chan<- error) {
	defer e.sendWg.Done()
	for {
		select {
		case <-e.stopCh:
			return
		case job := <-ch:
			err := e.Peer.SendHalo(job.ctx, job.toNode, job.pkt)
			done <- err
		}
	}
}

// Close shuts down the persistent per-direction sender goroutines cleanly.
func (e *NodeEngine) Close() {
	if e == nil {
		return
	}
	e.closeMu.Lock()
	if e.closed {
		e.closeMu.Unlock()
		return
	}
	e.closed = true
	close(e.stopCh)
	e.closeMu.Unlock()
	e.sendWg.Wait()
}

// SyncInitialHalos exchanges static bathymetry/solid masks and initial H across neighbors.
func (e *NodeEngine) SyncInitialHalos(ctx context.Context, syncTag uint64) error {
	e.Grid.ApplyGlobalBoundaryStatic()
	e.Grid.ApplyGlobalBoundaryH()
	e.Grid.ApplyGlobalBoundaryUV()

	if _, _, err := e.exchangeHaloBlocking(ctx, syncTag, StageStatic); err != nil {
		return err
	}
	if _, _, err := e.exchangeHaloBlocking(ctx, syncTag, StageH); err != nil {
		return err
	}
	e.Grid.ApplyGlobalBoundaryStatic()
	e.Grid.ApplyGlobalBoundaryH()
	return nil
}

// ExecuteBatch runs `count` consecutive distributed timesteps autonomously on this node,
// synchronized only by peer-to-peer halo arrivals keyed by (step, stage, fromDir).
func (e *NodeEngine) ExecuteBatch(ctx context.Context, startStep uint64, count int, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) (NodeStepMetrics, error) {
	if count <= 0 {
		count = 1
	}
	var agg NodeStepMetrics
	agg.NodeID = e.Domain.ID
	agg.Cells = e.Grid.W * e.Grid.H

	for i := 0; i < count; i++ {
		step := startStep + uint64(i)
		wantStats := computeStats && (i == count-1)
		m, err := e.ExecuteStep(ctx, step, params, net, overlapHalo, wantStats)
		if err != nil {
			return NodeStepMetrics{}, err
		}
		agg.ComputeNs += m.ComputeNs
		agg.CommNs += m.CommNs
		agg.TotalNs += m.TotalNs
		agg.HaloBytesSent += m.HaloBytesSent
		agg.HaloMsgsSent += m.HaloMsgsSent
		if wantStats {
			agg.Mass = m.Mass
			agg.KineticEnergy = m.KineticEnergy
		}
	}
	return agg, nil
}

// ExecuteStep runs one full distributed timestep.
// When overlapHalo is true, interior cells [2..W-1, 2..H-1] compute concurrently while
// outbound/inbound halo packets travel across the network, hiding communication latency.
func (e *NodeEngine) ExecuteStep(ctx context.Context, step uint64, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) (NodeStepMetrics, error) {
	tStart := time.Now()
	var computeNs, commNs, haloBytes int64
	var haloMsgs int

	if overlapHalo && e.activeCount > 0 {
		// --- Stage 1: Overlap UV halo exchange with StepHeightInterior ---
		tComm0 := time.Now()
		e.Grid.ApplyGlobalBoundaryUV()
		b1, m1, async1, err := e.startHaloSend(ctx, step, StageUV)
		if err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d UV halo send: %w", e.Domain.ID, step, err)
		}
		commNs += time.Since(tComm0).Nanoseconds()
		haloBytes += b1
		haloMsgs += m1

		tComp0 := time.Now()
		e.Grid.StepHeightInterior(params)
		computeNs += time.Since(tComp0).Nanoseconds()

		tWait0 := time.Now()
		if err := e.finishHaloRecv(ctx, step, StageUV, async1); err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d UV halo recv: %w", e.Domain.ID, step, err)
		}
		commNs += time.Since(tWait0).Nanoseconds()

		tComp0b := time.Now()
		e.Grid.StepHeightBorder(params)
		computeNs += time.Since(tComp0b).Nanoseconds()

		// --- Stage 2: Overlap updated H halo exchange with StepVelocityInterior ---
		tComm1 := time.Now()
		e.Grid.ApplyGlobalBoundaryH()
		b2, m2, async2, err := e.startHaloSend(ctx, step, StageH)
		if err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d H halo send: %w", e.Domain.ID, step, err)
		}
		commNs += time.Since(tComm1).Nanoseconds()
		haloBytes += b2
		haloMsgs += m2

		tComp1 := time.Now()
		e.Grid.StepVelocityInterior(params)
		computeNs += time.Since(tComp1).Nanoseconds()

		tWait1 := time.Now()
		if err := e.finishHaloRecv(ctx, step, StageH, async2); err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d H halo recv: %w", e.Domain.ID, step, err)
		}
		commNs += time.Since(tWait1).Nanoseconds()

		tComp1b := time.Now()
		e.Grid.StepVelocityBorder(params)
		computeNs += time.Since(tComp1b).Nanoseconds()
	} else {
		// Blocking baseline path (also used when N=1 with no active neighbors)
		tComm0 := time.Now()
		b1, m1, err := e.exchangeHaloBlocking(ctx, step, StageUV)
		if err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d UV halo: %w", e.Domain.ID, step, err)
		}
		e.Grid.ApplyGlobalBoundaryUV()
		commNs += time.Since(tComm0).Nanoseconds()
		haloBytes += b1
		haloMsgs += m1

		tComp0 := time.Now()
		e.Grid.StepHeight(params)
		computeNs += time.Since(tComp0).Nanoseconds()

		tComm1 := time.Now()
		b2, m2, err := e.exchangeHaloBlocking(ctx, step, StageH)
		if err != nil {
			return NodeStepMetrics{}, fmt.Errorf("node %d step %d H halo: %w", e.Domain.ID, step, err)
		}
		e.Grid.ApplyGlobalBoundaryH()
		commNs += time.Since(tComm1).Nanoseconds()
		haloBytes += b2
		haloMsgs += m2

		tComp1 := time.Now()
		e.Grid.StepVelocity(params)
		computeNs += time.Since(tComp1).Nanoseconds()
	}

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

func (e *NodeEngine) isSyncFast() bool {
	return e.fastPeer != nil && e.fastPeer.IsSyncFast()
}

// startHaloSend packs owned boundary edges and dispatches outbound halo sends.
// For zero-latency in-process peers, sends execute inline (~100 ns, zero channel hops);
// for TCP or delayed virtual links, sends run concurrently on persistent per-direction senders.
func (e *NodeEngine) startHaloSend(ctx context.Context, step uint64, stage uint8) (bytesSent int64, msgsSent int, async bool, err error) {
	if e.activeCount == 0 {
		return 0, 0, false, nil
	}
	fast := e.isSyncFast()
	for dir := partition.Dir(0); dir < 4; dir++ {
		if !e.activeDirs[dir] {
			continue
		}
		nbID := e.Domain.Neighbors[dir]
		pkt := e.packEdge(step, stage, dir)
		bytesSent += int64(pkt.WireBytes())
		msgsSent++
		if fast {
			if sErr := e.Peer.SendHalo(ctx, nbID, pkt); sErr != nil {
				return bytesSent, msgsSent, false, sErr
			}
		} else {
			e.sendCh[dir] <- haloSendJob{ctx: ctx, toNode: nbID, pkt: pkt}
		}
	}
	return bytesSent, msgsSent, !fast, nil
}

// finishHaloRecv receives all incoming neighbor halos directly on the worker goroutine
// (zero goroutine spawns; HaloInbox buffers out-of-order arrivals across directions),
// unpacks them into the ghost ring, and verifies all async outbound sends completed cleanly.
func (e *NodeEngine) finishHaloRecv(ctx context.Context, step uint64, stage uint8, async bool) error {
	var firstErr error
	for dir := partition.Dir(0); dir < 4; dir++ {
		if !e.activeDirs[dir] {
			continue
		}
		pkt, rErr := e.Peer.RecvHalo(ctx, step, stage, dir)
		if rErr != nil {
			if firstErr == nil {
				firstErr = rErr
			}
			continue
		}
		e.unpackEdge(stage, dir, pkt)
	}
	if async {
		for dir := partition.Dir(0); dir < 4; dir++ {
			if !e.activeDirs[dir] {
				continue
			}
			if sErr := <-e.sendDone[dir]; sErr != nil && firstErr == nil {
				firstErr = sErr
			}
		}
	}
	return firstErr
}

func (e *NodeEngine) exchangeHaloBlocking(ctx context.Context, step uint64, stage uint8) (bytesSent int64, msgsSent int, err error) {
	if e.activeCount == 0 {
		return 0, 0, nil
	}
	b, m, async, err := e.startHaloSend(ctx, step, stage)
	if err != nil {
		return b, m, err
	}
	if err := e.finishHaloRecv(ctx, step, stage, async); err != nil {
		return b, m, err
	}
	return b, m, nil
}

// packEdge extracts our owned interior border cells facing `dir` to send to the neighbor in `dir`.
// From the neighbor's perspective, this packet arrives from `dir.Opposite()`.
func (e *NodeEngine) packEdge(step uint64, stage uint8, dir partition.Dir) protocol.HaloPacket {
	g := e.Grid
	w, h, s := g.W, g.H, g.Stride
	isF32 := g.IsFloat32()
	pkt := protocol.HaloPacket{
		Step:    step,
		Stage:   stage,
		FromDir: uint8(dir.Opposite()),
		Float32: isF32,
	}

	edgeLen := h
	if dir == partition.DirNorth || dir == partition.DirSouth {
		edgeLen = w
	}

	if isF32 {
		switch stage {
		case StageH:
			vals := make([]float32, edgeLen)
			switch dir {
			case partition.DirNorth:
				copy(vals, g.HField32[1*s+1:1*s+1+w])
			case partition.DirSouth:
				copy(vals, g.HField32[h*s+1:h*s+1+w])
			case partition.DirWest:
				for y := 0; y < h; y++ {
					vals[y] = g.HField32[(y+1)*s+1]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					vals[y] = g.HField32[(y+1)*s+w]
				}
			}
			pkt.Floats32 = vals

		case StageUV:
			vals := make([]float32, edgeLen*2)
			switch dir {
			case partition.DirNorth:
				copy(vals[:w], g.U32[1*s+1:1*s+1+w])
				copy(vals[w:], g.V32[1*s+1:1*s+1+w])
			case partition.DirSouth:
				copy(vals[:w], g.U32[h*s+1:h*s+1+w])
				copy(vals[w:], g.V32[h*s+1:h*s+1+w])
			case partition.DirWest:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + 1
					vals[y] = g.U32[idx]
					vals[h+y] = g.V32[idx]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + w
					vals[y] = g.U32[idx]
					vals[h+y] = g.V32[idx]
				}
			}
			pkt.Floats32 = vals

		case StageStatic:
			bVals := make([]float32, edgeLen)
			solVals := make([]byte, edgeLen)
			switch dir {
			case partition.DirNorth:
				copy(bVals, g.B32[1*s+1:1*s+1+w])
				copy(solVals, g.Solid[1*s+1:1*s+1+w])
			case partition.DirSouth:
				copy(bVals, g.B32[h*s+1:h*s+1+w])
				copy(solVals, g.Solid[h*s+1:h*s+1+w])
			case partition.DirWest:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + 1
					bVals[y] = g.B32[idx]
					solVals[y] = g.Solid[idx]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + w
					bVals[y] = g.B32[idx]
					solVals[y] = g.Solid[idx]
				}
			}
			pkt.Floats32 = bVals
			pkt.Bytes = solVals
		}
		return pkt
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

	if g.IsFloat32() {
		switch stage {
		case StageH:
			vals := pkt.Floats32
			switch dir {
			case partition.DirNorth:
				copy(g.HField32[0*s+1:0*s+1+w], vals)
			case partition.DirSouth:
				copy(g.HField32[(h+1)*s+1:(h+1)*s+1+w], vals)
			case partition.DirWest:
				for y := 0; y < h; y++ {
					g.HField32[(y+1)*s+0] = vals[y]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					g.HField32[(y+1)*s+w+1] = vals[y]
				}
			}

		case StageUV:
			vals := pkt.Floats32
			switch dir {
			case partition.DirNorth:
				copy(g.U32[0*s+1:0*s+1+w], vals[:w])
				copy(g.V32[0*s+1:0*s+1+w], vals[w:])
			case partition.DirSouth:
				copy(g.U32[(h+1)*s+1:(h+1)*s+1+w], vals[:w])
				copy(g.V32[(h+1)*s+1:(h+1)*s+1+w], vals[w:])
			case partition.DirWest:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + 0
					g.U32[idx] = vals[y]
					g.V32[idx] = vals[h+y]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + w + 1
					g.U32[idx] = vals[y]
					g.V32[idx] = vals[h+y]
				}
			}

		case StageStatic:
			bVals := pkt.Floats32
			solVals := pkt.Bytes
			switch dir {
			case partition.DirNorth:
				copy(g.B32[0*s+1:0*s+1+w], bVals)
				copy(g.Solid[0*s+1:0*s+1+w], solVals)
			case partition.DirSouth:
				copy(g.B32[(h+1)*s+1:(h+1)*s+1+w], bVals)
				copy(g.Solid[(h+1)*s+1:(h+1)*s+1+w], solVals)
			case partition.DirWest:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + 0
					g.B32[idx] = bVals[y]
					g.Solid[idx] = solVals[y]
				}
			case partition.DirEast:
				for y := 0; y < h; y++ {
					idx := (y+1)*s + w + 1
					g.B32[idx] = bVals[y]
					g.Solid[idx] = solVals[y]
				}
			}
		}
		return
	}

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
	if g.IsFloat32() {
		for y := 0; y < g.H; y++ {
			sRow := (y + 1) * g.Stride
			dRow := y * g.W
			for x := 0; x < g.W; x++ {
				idx := sRow + x + 1
				hf[dRow+x] = g.HField32[idx] + g.B32[idx]
				sol[dRow+x] = g.Solid[idx]
			}
		}
		return hf, sol
	}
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
