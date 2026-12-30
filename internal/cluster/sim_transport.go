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
	Step(ctx context.Context, step uint64, params physics.Params, net NetConfig, computeStats bool) ([]NodeStepMetrics, error)
	GatherState(ctx context.Context) (*physics.GlobalState, error)
	GatherRender(ctx context.Context) (eta []float32, solid []uint8, err error)
	ApplySplash(ctx context.Context, gx, gy, radius, amplitude float64) error
	PaintObstacle(ctx context.Context, gx, gy, radius float64, solid uint8) error
	Close() error
}

// SimTransport executes each worker node in its own goroutine with isolated SubGrid state
// and peer-to-peer halo delivery through a configurable VirtualNetwork.
type SimTransport struct {
	mu      sync.Mutex
	plan    *partition.Plan
	nodes   []*simNode
	netCfg  NetConfig
	syncSeq uint64
}

type simNode struct {
	id     int
	engine *NodeEngine
	inbox  *HaloInbox
	rng    *rand.Rand
	rngMu  sync.Mutex
}

type simPeer struct {
	owner     *simNode
	transport *SimTransport
}

func NewSimTransport() *SimTransport {
	return &SimTransport{}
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

func (p *simPeer) SendHalo(ctx context.Context, toNode int, pkt protocol.HaloPacket) error {
	netCfg := p.transport.getNetConfig()
	delay := computeSimulatedLinkDelay(netCfg, pkt, p.owner)
	if delay > 0 {
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	target := p.transport.nodes[toNode]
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
		bytes := float64(18 + len(pkt.Floats)*8 + len(pkt.Bytes))
		// bytes / (MB/s * 1e6) seconds -> * 1e3 ms
		ms += (bytes / (net.BandwidthMBps * 1e6)) * 1000.0
	}
	if ms <= 0 {
		return 0
	}
	return time.Duration(ms * float64(time.Millisecond))
}

func (t *SimTransport) getNetConfig() NetConfig {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.netCfg
}

func (t *SimTransport) Init(ctx context.Context, plan *partition.Plan, grids []*physics.SubGrid, net NetConfig) error {
	t.mu.Lock()
	t.plan = plan
	t.netCfg = net
	nodes := make([]*simNode, len(plan.Domains))
	for i, dom := range plan.Domains {
		sn := &simNode{
			id:    dom.ID,
			inbox: NewHaloInbox(),
			rng:   rand.New(rand.NewSource(int64(dom.ID)*3571 + time.Now().UnixNano())),
		}
		sn.engine = NewNodeEngine(dom, grids[i], &simPeer{owner: sn, transport: t})
		nodes[i] = sn
	}
	t.nodes = nodes
	t.mu.Unlock()

	return t.syncAllHalos(ctx)
}

func (t *SimTransport) syncAllHalos(ctx context.Context) error {
	tag := (uint64(1) << 63) | atomic.AddUint64(&t.syncSeq, 1)
	var wg sync.WaitGroup
	errCh := make(chan error, len(t.nodes))
	for _, n := range t.nodes {
		wg.Add(1)
		go func(node *simNode) {
			defer wg.Done()
			if err := node.engine.SyncInitialHalos(ctx, tag); err != nil {
				errCh <- err
			}
		}(n)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func (t *SimTransport) Step(ctx context.Context, step uint64, params physics.Params, net NetConfig, computeStats bool) ([]NodeStepMetrics, error) {
	t.mu.Lock()
	t.netCfg = net
	nodes := t.nodes
	t.mu.Unlock()

	results := make([]NodeStepMetrics, len(nodes))
	errCh := make(chan error, len(nodes))
	var wg sync.WaitGroup

	for i, n := range nodes {
		wg.Add(1)
		go func(idx int, node *simNode) {
			defer wg.Done()
			m, err := node.engine.ExecuteStep(ctx, step, params, net, computeStats)
			if err != nil {
				errCh <- err
				return
			}
			results[idx] = m
		}(i, n)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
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
	t.nodes = nil
	t.mu.Unlock()
	return nil
}
