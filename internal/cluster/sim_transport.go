package cluster

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
	"hydromesh/internal/protocol"
)

// Backend is the pluggable execution & transport abstraction for worker nodes.
// Both SimTransport (in-process virtual network) and TCPTransport (real OS processes/sockets)
// implement this interface identically.
type Backend interface {
	Mode() TransportMode
	NodeAddresses() []string
	Init(ctx context.Context, plan *partition.Plan, grids []*physics.SubGrid, net NetConfig) error
	Step(ctx context.Context, step uint64, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) ([]NodeStepMetrics, error)
	StepBatch(ctx context.Context, startStep uint64, count int, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) ([]NodeStepMetrics, error)
	GatherState(ctx context.Context) (*physics.GlobalState, error)
	GatherRender(ctx context.Context) (eta []float32, solid []uint8, err error)
	ApplySplash(ctx context.Context, gx, gy, radius, amplitude float64) error
	PaintObstacle(ctx context.Context, gx, gy, radius float64, solid uint8) error
	Close() error
}

type simJobKind uint8

const (
	simJobStepBatch simJobKind = iota
	simJobSyncHalos
)

type simJob struct {
	kind         simJobKind
	ctx          context.Context
	startStep    uint64
	count        int
	params       physics.Params
	net          NetConfig
	overlapHalo  bool
	computeStats bool
	syncTag      uint64
	resultSlot   *NodeStepMetrics
	errSlot      *error
	wg           *sync.WaitGroup
}

// SimTransport executes each worker node on a persistent goroutine with isolated SubGrid state
// and peer-to-peer halo delivery through a configurable VirtualNetwork.
type SimTransport struct {
	mu       sync.Mutex
	plan     *partition.Plan
	nodes    []*simNode
	netCfg   atomic.Pointer[NetConfig]
	syncSeq  uint64
	workerWg sync.WaitGroup
}

type simNode struct {
	id     int
	engine *NodeEngine
	inbox  *HaloInbox
	rng    *rand.Rand
	rngMu  sync.Mutex
	jobCh  chan simJob
	stopCh chan struct{}
}

type simPeer struct {
	owner     *simNode
	transport *SimTransport
	peers     []*simNode // immutable snapshot for this partition generation
}

func NewSimTransport() *SimTransport {
	t := &SimTransport{}
	def := DefaultNetConfig()
	t.netCfg.Store(&def)
	return t
}

func (t *SimTransport) Mode() TransportMode { return TransportSimulated }

func (t *SimTransport) NodeAddresses() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	addrs := make([]string, len(t.nodes))
	for i := range t.nodes {
		addrs[i] = fmt.Sprintf("sim://node-%d", i)
	}
	return addrs
}

func (p *simPeer) IsSyncFast() bool {
	nc := p.transport.netCfg.Load()
	return nc == nil || (nc.LatencyMs <= 0 && nc.JitterMs <= 0 && nc.BandwidthMBps <= 0)
}

func (p *simPeer) SendHalo(ctx context.Context, toNode int, pkt protocol.HaloPacket) error {
	nc := p.transport.netCfg.Load()
	if nc != nil {
		delay := computeSimulatedLinkDelay(*nc, pkt, p.owner)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
	}
	target := p.peers[toNode]
	target.inbox.Deliver(pkt)
	return nil
}

func (p *simPeer) RecvHalo(ctx context.Context, step uint64, stage uint8, fromDir partition.Dir) (protocol.HaloPacket, error) {
	return p.owner.inbox.Receive(ctx, step, stage, fromDir)
}

func computeSimulatedLinkDelay(net NetConfig, pkt protocol.HaloPacket, rngOwner *simNode) time.Duration {
	if net.LatencyMs <= 0 && net.JitterMs <= 0 && net.BandwidthMBps <= 0 {
		return 0
	}
	ms := net.LatencyMs
	if net.JitterMs > 0 && rngOwner != nil {
		rngOwner.rngMu.Lock()
		j := (rngOwner.rng.Float64()*2.0 - 1.0) * net.JitterMs
		rngOwner.rngMu.Unlock()
		ms += j
	}
	if net.BandwidthMBps > 0 {
		bytes := float64(pkt.WireBytes())
		// bytes / (MB/s * 1e6) seconds -> * 1e3 ms
		ms += (bytes / (net.BandwidthMBps * 1e6)) * 1000.0
	}
	if ms <= 0 {
		return 0
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func (t *SimTransport) closeWorkersLocked() {
	for _, n := range t.nodes {
		close(n.stopCh)
	}
	t.workerWg.Wait()
	for _, n := range t.nodes {
		if n.engine != nil {
			n.engine.Close()
		}
	}
	t.nodes = nil
}

func (t *SimTransport) nodeWorkerLoop(n *simNode) {
	defer t.workerWg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case job := <-n.jobCh:
			switch job.kind {
			case simJobStepBatch:
				m, err := n.engine.ExecuteBatch(job.ctx, job.startStep, job.count, job.params, job.net, job.overlapHalo, job.computeStats)
				if err != nil {
					*job.errSlot = err
				} else {
					*job.resultSlot = m
				}
			case simJobSyncHalos:
				if err := n.engine.SyncInitialHalos(job.ctx, job.syncTag); err != nil {
					*job.errSlot = err
				}
			}
			job.wg.Done()
		}
	}
}

func (t *SimTransport) Init(ctx context.Context, plan *partition.Plan, grids []*physics.SubGrid, net NetConfig) error {
	t.mu.Lock()
	t.closeWorkersLocked()

	t.plan = plan
	netCopy := net
	t.netCfg.Store(&netCopy)

	nodes := make([]*simNode, len(plan.Domains))
	for i, dom := range plan.Domains {
		nodes[i] = &simNode{
			id:     dom.ID,
			inbox:  NewHaloInbox(),
			rng:    rand.New(rand.NewSource(int64(dom.ID)*3571 + time.Now().UnixNano())),
			jobCh:  make(chan simJob, 1),
			stopCh: make(chan struct{}),
		}
	}
	for i, dom := range plan.Domains {
		peer := &simPeer{owner: nodes[i], transport: t, peers: nodes}
		nodes[i].engine = NewNodeEngine(dom, grids[i], peer)
		t.workerWg.Add(1)
		go t.nodeWorkerLoop(nodes[i])
	}
	t.nodes = nodes
	t.mu.Unlock()

	return t.syncAllHalos(ctx)
}

func (t *SimTransport) syncAllHalos(ctx context.Context) error {
	t.mu.Lock()
	nodes := t.nodes
	t.mu.Unlock()

	tag := (uint64(1) << 63) | atomic.AddUint64(&t.syncSeq, 1)
	errs := make([]error, len(nodes))
	var wg sync.WaitGroup
	wg.Add(len(nodes))
	for i, n := range nodes {
		n.jobCh <- simJob{
			kind:    simJobSyncHalos,
			ctx:     ctx,
			syncTag: tag,
			errSlot: &errs[i],
			wg:      &wg,
		}
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (t *SimTransport) Step(ctx context.Context, step uint64, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) ([]NodeStepMetrics, error) {
	return t.StepBatch(ctx, step, 1, params, net, overlapHalo, computeStats)
}

func (t *SimTransport) StepBatch(ctx context.Context, startStep uint64, count int, params physics.Params, net NetConfig, overlapHalo bool, computeStats bool) ([]NodeStepMetrics, error) {
	t.mu.Lock()
	nodes := t.nodes
	t.mu.Unlock()

	netCopy := net
	t.netCfg.Store(&netCopy)

	results := make([]NodeStepMetrics, len(nodes))
	errs := make([]error, len(nodes))
	var wg sync.WaitGroup
	wg.Add(len(nodes))

	for i, n := range nodes {
		n.jobCh <- simJob{
			kind:         simJobStepBatch,
			ctx:          ctx,
			startStep:    startStep,
			count:        count,
			params:       params,
			net:          net,
			overlapHalo:  overlapHalo,
			computeStats: computeStats,
			resultSlot:   &results[i],
			errSlot:      &errs[i],
			wg:           &wg,
		}
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}
	return results, nil
}

func (t *SimTransport) GatherState(ctx context.Context) (*physics.GlobalState, error) {
	t.mu.Lock()
	plan := t.plan
	nodes := t.nodes
	t.mu.Unlock()

	grids := make([]*physics.SubGrid, len(nodes))
	for i, n := range nodes {
		grids[i] = n.engine.Grid
	}
	return plan.Gather(grids), nil
}

func (t *SimTransport) GatherRender(ctx context.Context) ([]float32, []uint8, error) {
	t.mu.Lock()
	plan := t.plan
	nodes := t.nodes
	t.mu.Unlock()

	total := plan.GlobalW * plan.GlobalH
	eta := make([]float32, total)
	solid := make([]uint8, total)

	var wg sync.WaitGroup
	for _, n := range nodes {
		wg.Add(1)
		go func(node *simNode) {
			defer wg.Done()
			dom := node.engine.Domain
			g := node.engine.Grid
			if g.IsFloat32() {
				for y := 0; y < dom.Rect.H; y++ {
					gRow := (dom.Rect.Y0 + y) * plan.GlobalW
					sRow := (y + 1) * g.Stride
					for x := 0; x < dom.Rect.W; x++ {
						sIdx := sRow + x + 1
						gIdx := gRow + dom.Rect.X0 + x
						eta[gIdx] = g.HField32[sIdx] + g.B32[sIdx]
						solid[gIdx] = g.Solid[sIdx]
					}
				}
				return
			}
			for y := 0; y < dom.Rect.H; y++ {
				gRow := (dom.Rect.Y0 + y) * plan.GlobalW
				sRow := (y + 1) * g.Stride
				for x := 0; x < dom.Rect.W; x++ {
					sIdx := sRow + x + 1
					gIdx := gRow + dom.Rect.X0 + x
					eta[gIdx] = float32(g.HField[sIdx] + g.B[sIdx])
					solid[gIdx] = g.Solid[sIdx]
				}
			}
		}(n)
	}
	wg.Wait()
	return eta, solid, nil
}

func (t *SimTransport) ApplySplash(ctx context.Context, gx, gy, radius, amplitude float64) error {
	t.mu.Lock()
	nodes := t.nodes
	t.mu.Unlock()

	for _, n := range nodes {
		n.engine.ApplySplashGlobal(gx, gy, radius, amplitude)
	}
	return t.syncAllHalos(ctx)
}

func (t *SimTransport) PaintObstacle(ctx context.Context, gx, gy, radius float64, solidVal uint8) error {
	t.mu.Lock()
	nodes := t.nodes
	t.mu.Unlock()

	for _, n := range nodes {
		n.engine.PaintObstacleGlobal(gx, gy, radius, solidVal)
	}
	return t.syncAllHalos(ctx)
}

func (t *SimTransport) Close() error {
	t.mu.Lock()
	t.closeWorkersLocked()
	t.mu.Unlock()
	return nil
}
