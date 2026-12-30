package cluster

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
	"hydromesh/internal/protocol"
)

// Wire DTOs for coordinator <-> TCP worker RPCs.
type wireInitReq struct {
	Domain        partition.Subdomain `json:"domain"`
	NeighborAddrs [4]string           `json:"neighborAddrs"`
	Net           NetConfig           `json:"net"`
	// Binary grid arrays encoded as base64? No — we append them right after JSON with a 4-byte length prefix!
}

type wireStepReq struct {
	Step         uint64         `json:"step"`
	Params       physics.Params `json:"params"`
	Net          NetConfig      `json:"net"`
	ComputeStats bool           `json:"computeStats"`
}

type wireSyncReq struct {
	SyncTag uint64 `json:"syncTag"`
}

type wireSplashReq struct {
	GX        float64 `json:"gx"`
	GY        float64 `json:"gy"`
	Radius    float64 `json:"radius"`
	Amplitude float64 `json:"amplitude"`
}

type wireObstacleReq struct {
	GX     float64 `json:"gx"`
	GY     float64 `json:"gy"`
	Radius float64 `json:"radius"`
	Solid  uint8   `json:"solid"`
}

// ---------- Worker Server Side (`hydromesh worker`) ----------

// TCPWorkerServer runs inside an independent OS process (or remote machine),
// listening on TCP for both coordinator control RPCs and direct peer-to-peer halo frames.
type TCPWorkerServer struct {
	listener net.Listener
	addr     string

	mu            sync.RWMutex
	engine        *NodeEngine
	inbox         *HaloInbox
	neighborAddrs [4]string
	netCfg        NetConfig
	peerConns     map[int]*lockedTCPConn
	rng           *rand.Rand
	rngMu         sync.Mutex

	shutdownCh chan struct{}
	once       sync.Once
}

type lockedTCPConn struct {
	mu   sync.Mutex
	conn net.Conn
	bw   *bufio.Writer
}

func (lc *lockedTCPConn) writeFrame(typ protocol.MsgType, payload []byte) error {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if err := protocol.WriteFrame(lc.bw, typ, payload); err != nil {
		return err
	}
	return lc.bw.Flush()
}

func (lc *lockedTCPConn) close() {
	lc.mu.Lock()
	defer lc.mu.Unlock()
	if lc.conn != nil {
		_ = lc.conn.Close()
		lc.conn = nil
	}
}

// RunTCPWorkerServer binds listenAddr (e.g., "127.0.0.1:0" or ":9101"), prints
// "READY <addr>" to stdout if announceReady is true, and serves until shutdown or ctx cancellation.
func RunTCPWorkerServer(ctx context.Context, listenAddr string, announceReady bool) error {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("worker listen %s: %w", listenAddr, err)
	}
	srv := &TCPWorkerServer{
		listener:   ln,
		addr:       ln.Addr().String(),
		inbox:      NewHaloInbox(),
		peerConns:  make(map[int]*lockedTCPConn),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
		shutdownCh: make(chan struct{}),
	}

	if announceReady {
		fmt.Printf("READY %s\n", srv.addr)
	}

	go func() {
		select {
		case <-ctx.Done():
			srv.stop()
		case <-srv.shutdownCh:
		}
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-srv.shutdownCh:
				return nil
			default:
				return err
			}
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		go srv.handleConn(conn)
	}
}

func (s *TCPWorkerServer) stop() {
	s.once.Do(func() {
		close(s.shutdownCh)
		_ = s.listener.Close()
		s.closePeerConns()
	})
}

func (s *TCPWorkerServer) closePeerConns() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, pc := range s.peerConns {
		pc.close()
		delete(s.peerConns, id)
	}
}

// Implement HaloPeer on TCPWorkerServer for direct peer-to-peer TCP halo exchange.
func (s *TCPWorkerServer) SendHalo(ctx context.Context, toNode int, pkt protocol.HaloPacket) error {
	s.mu.RLock()
	netCfg := s.netCfg
	var targetAddr string
	if s.engine != nil {
		for d := partition.Dir(0); d < 4; d++ {
			if s.engine.Domain.Neighbors[d] == toNode {
				targetAddr = s.neighborAddrs[d]
				break
			}
		}
	}
	s.mu.RUnlock()

	if targetAddr == "" {
		return fmt.Errorf("no TCP address for neighbor node %d", toNode)
	}

	// Optional simulated extra network latency/jitter/bandwidth on top of real TCP
	if netCfg.LatencyMs > 0 || netCfg.JitterMs > 0 || netCfg.BandwidthMBps > 0 {
		ms := netCfg.LatencyMs
		if netCfg.JitterMs > 0 {
			s.rngMu.Lock()
			ms += (s.rng.Float64()*2.0 - 1.0) * netCfg.JitterMs
			s.rngMu.Unlock()
		}
		if netCfg.BandwidthMBps > 0 {
			bytes := float64(18 + len(pkt.Floats)*8 + len(pkt.Bytes))
			ms += (bytes / (netCfg.BandwidthMBps * 1e6)) * 1000.0
		}
		if ms > 0 {
			timer := time.NewTimer(time.Duration(ms * float64(time.Millisecond)))
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
		}
	}

	pc, err := s.getOrDialPeer(toNode, targetAddr)
	if err != nil {
		return err
	}
	payload := protocol.EncodeHalo(pkt)
	if err := pc.writeFrame(protocol.MsgHalo, payload); err != nil {
		// Retry once on broken pipe / stale connection
		s.dropPeer(toNode)
		pc, err = s.getOrDialPeer(toNode, targetAddr)
		if err != nil {
			return err
		}
		return pc.writeFrame(protocol.MsgHalo, payload)
	}
	return nil
}

func (s *TCPWorkerServer) RecvHalo(ctx context.Context, step uint64, stage uint8, fromDir partition.Dir) (protocol.HaloPacket, error) {
	return s.inbox.Receive(ctx, step, stage, fromDir)
}

func (s *TCPWorkerServer) getOrDialPeer(nodeID int, addr string) (*lockedTCPConn, error) {
	s.mu.RLock()
	pc, ok := s.peerConns[nodeID]
	s.mu.RUnlock()
	if ok {
		return pc, nil
	}

	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial peer node %d (%s): %w", nodeID, addr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	newPC := &lockedTCPConn{conn: conn, bw: bufio.NewWriterSize(conn, 64*1024)}

	s.mu.Lock()
	if existing, exists := s.peerConns[nodeID]; exists {
		s.mu.Unlock()
		_ = conn.Close()
		return existing, nil
	}
	s.peerConns[nodeID] = newPC
	s.mu.Unlock()
	return newPC, nil
}

func (s *TCPWorkerServer) dropPeer(nodeID int) {
	s.mu.Lock()
	if pc, ok := s.peerConns[nodeID]; ok {
		pc.close()
		delete(s.peerConns, nodeID)
	}
	s.mu.Unlock()
}

func (s *TCPWorkerServer) handleConn(conn net.Conn) {
	defer conn.Close()
	br := bufio.NewReaderSize(conn, 128*1024)
	bw := bufio.NewWriterSize(conn, 128*1024)

	for {
		typ, payload, err := protocol.ReadFrame(br)
		if err != nil {
			if err != io.EOF {
				// Connection dropped or server shutting down
			}
			return
		}

		switch typ {
		case protocol.MsgHalo:
			pkt, err := protocol.DecodeHalo(payload)
			if err == nil {
				s.inbox.Deliver(pkt)
			}

		case protocol.MsgPing:
			_ = protocol.WriteFrame(bw, protocol.MsgPong, nil)
			_ = bw.Flush()

		case protocol.MsgInit:
			if err := s.handleInit(payload); err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
			} else {
				_ = protocol.WriteFrame(bw, protocol.MsgInitAck, nil)
			}
			_ = bw.Flush()

		case protocol.MsgSyncStatic:
			var req wireSyncReq
			if err := json.Unmarshal(payload, &req); err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
			} else {
				s.mu.RLock()
				eng := s.engine
				s.mu.RUnlock()
				if eng == nil {
					_ = protocol.WriteFrame(bw, protocol.MsgError, []byte("worker not initialized"))
				} else if err := eng.SyncInitialHalos(context.Background(), req.SyncTag); err != nil {
					_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
				} else {
					_ = protocol.WriteFrame(bw, protocol.MsgAck, nil)
				}
			}
			_ = bw.Flush()

		case protocol.MsgStep:
			var req wireStepReq
			if err := json.Unmarshal(payload, &req); err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
				_ = bw.Flush()
				continue
			}
			s.mu.Lock()
			s.netCfg = req.Net
			eng := s.engine
			s.mu.Unlock()
			if eng == nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte("worker not initialized"))
				_ = bw.Flush()
				continue
			}
			metrics, err := eng.ExecuteStep(context.Background(), req.Step, req.Params, req.Net, req.ComputeStats)
			if err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
			} else {
				_ = protocol.WriteJSON(bw, protocol.MsgStepDone, metrics)
			}
			_ = bw.Flush()

		case protocol.MsgSnapshotReq:
			s.mu.RLock()
			eng := s.engine
			s.mu.RUnlock()
			if eng == nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte("worker not initialized"))
			} else {
				data := packSubGridBinary(eng.Grid)
				_ = protocol.WriteFrame(bw, protocol.MsgSnapshotResp, data)
			}
			_ = bw.Flush()

		case protocol.MsgRenderReq:
			s.mu.RLock()
			eng := s.engine
			s.mu.RUnlock()
			if eng == nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte("worker not initialized"))
			} else {
				eta, solid := eng.PackRenderTile()
				buf := make([]byte, len(eta)*4+len(solid))
				for i, v := range eta {
					binary.LittleEndian.PutUint32(buf[i*4:(i+1)*4], math.Float32bits(v))
				}
				copy(buf[len(eta)*4:], solid)
				_ = protocol.WriteFrame(bw, protocol.MsgRenderResp, buf)
			}
			_ = bw.Flush()

		case protocol.MsgSplash:
			var req wireSplashReq
			if err := json.Unmarshal(payload, &req); err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
			} else {
				s.mu.RLock()
				eng := s.engine
				s.mu.RUnlock()
				if eng != nil {
					eng.ApplySplashGlobal(req.GX, req.GY, req.Radius, req.Amplitude)
				}
				_ = protocol.WriteFrame(bw, protocol.MsgAck, nil)
			}
			_ = bw.Flush()

		case protocol.MsgObstacle:
			var req wireObstacleReq
			if err := json.Unmarshal(payload, &req); err != nil {
				_ = protocol.WriteFrame(bw, protocol.MsgError, []byte(err.Error()))
			} else {
				s.mu.RLock()
				eng := s.engine
				s.mu.RUnlock()
				if eng != nil {
					eng.PaintObstacleGlobal(req.GX, req.GY, req.Radius, req.Solid)
				}
				_ = protocol.WriteFrame(bw, protocol.MsgAck, nil)
			}
			_ = bw.Flush()

		case protocol.MsgShutdown:
			_ = protocol.WriteFrame(bw, protocol.MsgAck, nil)
			_ = bw.Flush()
			go s.stop()
			return
		}
	}
}

func (s *TCPWorkerServer) handleInit(payload []byte) error {
	if len(payload) < 4 {
		return fmt.Errorf("init payload too short")
	}
	metaLen := int(binary.BigEndian.Uint32(payload[0:4]))
	if len(payload) < 4+metaLen {
		return fmt.Errorf("init payload truncated")
	}
	var meta wireInitReq
	if err := json.Unmarshal(payload[4:4+metaLen], &meta); err != nil {
		return err
	}
	sg, err := unpackSubGridBinary(meta.Domain.Rect.W, meta.Domain.Rect.H, meta.Domain.Edges, payload[4+metaLen:])
	if err != nil {
		return err
	}

	s.closePeerConns()
	s.mu.Lock()
	s.inbox.Reset()
	s.neighborAddrs = meta.NeighborAddrs
	s.netCfg = meta.Net
	s.engine = NewNodeEngine(meta.Domain, sg, s)
	s.mu.Unlock()
	return nil
}

// packSubGridBinary packs interior (H, U, V, B as float64 + Solid as uint8) compactly.
func packSubGridBinary(g *physics.SubGrid) []byte {
	n := g.W * g.H
	// 4 float64 arrays + 1 uint8 array
	buf := make([]byte, n*4*8+n)
	offH := 0
	offU := n * 8
	offV := n * 16
	offB := n * 24
	offS := n * 32
	idxOut := 0
	for y := 1; y <= g.H; y++ {
		row := y * g.Stride
		for x := 1; x <= g.W; x++ {
			idx := row + x
			binary.LittleEndian.PutUint64(buf[offH+idxOut*8:], math.Float64bits(g.HField[idx]))
			binary.LittleEndian.PutUint64(buf[offU+idxOut*8:], math.Float64bits(g.U[idx]))
			binary.LittleEndian.PutUint64(buf[offV+idxOut*8:], math.Float64bits(g.V[idx]))
			binary.LittleEndian.PutUint64(buf[offB+idxOut*8:], math.Float64bits(g.B[idx]))
			buf[offS+idxOut] = g.Solid[idx]
			idxOut++
		}
	}
	return buf
}

func unpackSubGridBinary(w, h int, edges physics.EdgeFlags, buf []byte) (*physics.SubGrid, error) {
	n := w * h
	expected := n*4*8 + n
	if len(buf) != expected {
		return nil, fmt.Errorf("subgrid binary mismatch: got %d, want %d", len(buf), expected)
	}
	sg := physics.NewSubGrid(w, h, edges)
	offH := 0
	offU := n * 8
	offV := n * 16
	offB := n * 24
	offS := n * 32
	idxIn := 0
	for y := 1; y <= h; y++ {
		row := y * sg.Stride
		for x := 1; x <= w; x++ {
			idx := row + x
			sg.HField[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offH+idxIn*8:]))
			sg.U[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offU+idxIn*8:]))
			sg.V[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offV+idxIn*8:]))
			sg.B[idx] = math.Float64frombits(binary.LittleEndian.Uint64(buf[offB+idxIn*8:]))
			sg.Solid[idx] = buf[offS+idxIn]
			idxIn++
		}
	}
	sg.ApplyGlobalBoundaryStatic()
	sg.ApplyGlobalBoundaryH()
	sg.ApplyGlobalBoundaryUV()
	return sg, nil
}

// ---------- Coordinator Client Side (TCPTransport) ----------

type tcpWorkerHandle struct {
	addr     string
	external bool
	cmd      *exec.Cmd
	mu       sync.Mutex
	conn     net.Conn
	br       *bufio.Reader
	bw       *bufio.Writer
}

func (h *tcpWorkerHandle) rpc(typ protocol.MsgType, payload []byte) (protocol.MsgType, []byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := protocol.WriteFrame(h.bw, typ, payload); err != nil {
		return 0, nil, err
	}
	if err := h.bw.Flush(); err != nil {
		return 0, nil, err
	}
	rTyp, rPayload, err := protocol.ReadFrame(h.br)
	if err != nil {
		return 0, nil, err
	}
	if rTyp == protocol.MsgError {
		return rTyp, nil, fmt.Errorf("worker %s error: %s", h.addr, string(rPayload))
	}
	return rTyp, rPayload, nil
}

func (h *tcpWorkerHandle) close() {
	h.mu.Lock()
	if h.conn != nil {
		if !h.external {
			_ = protocol.WriteFrame(h.bw, protocol.MsgShutdown, nil)
			_ = h.bw.Flush()
		}
		_ = h.conn.Close()
		h.conn = nil
	}
	h.mu.Unlock()
	if h.cmd != nil && h.cmd.Process != nil {
		done := make(chan struct{})
		go func() {
			_ = h.cmd.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(1 * time.Second):
			_ = h.cmd.Process.Kill()
			<-done
		}
	}
}

// TCPTransport orchestrates real OS worker processes (and/or remote TCP workers).
type TCPTransport struct {
	mu              sync.Mutex
	workerBinary    string
	externalWorkers []string
	plan            *partition.Plan
	workers         []*tcpWorkerHandle
	syncSeq         uint64
}

func NewTCPTransport(workerBinary string, externalWorkers []string) *TCPTransport {
	if workerBinary == "" {
		if exe, err := os.Executable(); err == nil {
			workerBinary = exe
		}
	}
	return &TCPTransport{
		workerBinary:    workerBinary,
		externalWorkers: append([]string(nil), externalWorkers...),
	}
}

func (t *TCPTransport) Mode() TransportMode { return TransportTCP }

func (t *TCPTransport) NodeAddresses() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, len(t.workers))
	for i, w := range t.workers {
		out[i] = w.addr
	}
	return out
}

func (t *TCPTransport) ensureWorkerCount(n int) error {
	// If we have too many workers, shut down the extras
	for len(t.workers) > n {
		last := t.workers[len(t.workers)-1]
		t.workers = t.workers[:len(t.workers)-1]
		last.close()
	}

	// If we need more workers, connect external workers first, then spawn local OS processes
	for len(t.workers) < n {
		idx := len(t.workers)
		if idx < len(t.externalWorkers) {
			h, err := dialWorker(t.externalWorkers[idx], true, nil)
			if err != nil {
				return fmt.Errorf("connect external worker %s: %w", t.externalWorkers[idx], err)
			}
			t.workers = append(t.workers, h)
			continue
		}
		h, err := spawnLocalWorker(t.workerBinary)
		if err != nil {
			return err
		}
		t.workers = append(t.workers, h)
	}
	return nil
}

func dialWorker(addr string, external bool, cmd *exec.Cmd) (*tcpWorkerHandle, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	h := &tcpWorkerHandle{
		addr:     addr,
		external: external,
		cmd:      cmd,
		conn:     conn,
		br:       bufio.NewReaderSize(conn, 128*1024),
		bw:       bufio.NewWriterSize(conn, 128*1024),
	}
	if _, _, err := h.rpc(protocol.MsgPing, nil); err != nil {
		h.close()
		return nil, fmt.Errorf("ping worker %s: %w", addr, err)
	}
	return h, nil
}

func spawnLocalWorker(binaryPath string) (*tcpWorkerHandle, error) {
	if binaryPath == "" {
		return nil, fmt.Errorf("worker binary path not configured")
	}
	cmd := exec.Command(binaryPath, "worker", "--listen", "127.0.0.1:0")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("worker stdout pipe: %w", err)
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start worker process (%s): %w", binaryPath, err)
	}

	// Wait for "READY 127.0.0.1:<port>"
	addrCh := make(chan string, 1)
	errCh := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if strings.HasPrefix(line, "READY ") {
				addrCh <- strings.TrimSpace(strings.TrimPrefix(line, "READY "))
				return
			}
		}
		if sErr := scanner.Err(); sErr != nil {
			errCh <- sErr
		} else {
			errCh <- fmt.Errorf("worker exited before reporting READY")
		}
	}()

	select {
	case addr := <-addrCh:
		h, err := dialWorker(addr, false, cmd)
		if err != nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return nil, err
		}
		return h, nil
	case err := <-errCh:
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, err
	case <-time.After(10 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, fmt.Errorf("timed out waiting for worker process to start")
	}
}

func (t *TCPTransport) Init(ctx context.Context, plan *partition.Plan, grids []*physics.SubGrid, netCfg NetConfig) error {
	t.mu.Lock()
	if err := t.ensureWorkerCount(plan.NodeCount); err != nil {
		t.mu.Unlock()
		return err
	}
	t.plan = plan
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	// Phase 1: Send MsgInit to all N workers concurrently (barrier before halos)
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for i, dom := range plan.Domains {
		var nbAddrs [4]string
		for d := partition.Dir(0); d < 4; d++ {
			if nb := dom.Neighbors[d]; nb >= 0 {
				nbAddrs[d] = workers[nb].addr
			}
		}
		metaBytes, err := json.Marshal(wireInitReq{
			Domain:        dom,
			NeighborAddrs: nbAddrs,
			Net:           netCfg,
		})
		if err != nil {
			return err
		}
		gridBytes := packSubGridBinary(grids[i])
		payload := make([]byte, 4+len(metaBytes)+len(gridBytes))
		binary.BigEndian.PutUint32(payload[0:4], uint32(len(metaBytes)))
		copy(payload[4:4+len(metaBytes)], metaBytes)
		copy(payload[4+len(metaBytes):], gridBytes)

		wg.Add(1)
		go func(w *tcpWorkerHandle, p []byte) {
			defer wg.Done()
			if _, _, err := w.rpc(protocol.MsgInit, p); err != nil {
				errCh <- err
			}
		}(workers[i], payload)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}

	// Phase 2: Synchronize static B/Solid and initial H halos across peer workers
	return t.syncAllHalos(workers)
}

func (t *TCPTransport) syncAllHalos(workers []*tcpWorkerHandle) error {
	tag := (uint64(1) << 63) | atomic.AddUint64(&t.syncSeq, 1)
	payload, _ := json.Marshal(wireSyncReq{SyncTag: tag})
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for _, w := range workers {
		wg.Add(1)
		go func(wh *tcpWorkerHandle) {
			defer wg.Done()
			if _, _, err := wh.rpc(protocol.MsgSyncStatic, payload); err != nil {
				errCh <- err
			}
		}(w)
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

func (t *TCPTransport) Step(ctx context.Context, step uint64, params physics.Params, netCfg NetConfig, computeStats bool) ([]NodeStepMetrics, error) {
	t.mu.Lock()
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	payload, err := json.Marshal(wireStepReq{
		Step:         step,
		Params:       params,
		Net:          netCfg,
		ComputeStats: computeStats,
	})
	if err != nil {
		return nil, err
	}

	results := make([]NodeStepMetrics, len(workers))
	errCh := make(chan error, len(workers))
	var wg sync.WaitGroup

	for i, w := range workers {
		wg.Add(1)
		go func(idx int, wh *tcpWorkerHandle) {
			defer wg.Done()
			_, resp, err := wh.rpc(protocol.MsgStep, payload)
			if err != nil {
				errCh <- err
				return
			}
			var m NodeStepMetrics
			if err := json.Unmarshal(resp, &m); err != nil {
				errCh <- err
				return
			}
			results[idx] = m
		}(i, w)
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

func (t *TCPTransport) GatherState(ctx context.Context) (*physics.GlobalState, error) {
	t.mu.Lock()
	plan := t.plan
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	grids := make([]*physics.SubGrid, len(workers))
	errCh := make(chan error, len(workers))
	var wg sync.WaitGroup

	for i, w := range workers {
		dom := plan.Domains[i]
		wg.Add(1)
		go func(idx int, wh *tcpWorkerHandle, d partition.Subdomain) {
			defer wg.Done()
			_, resp, err := wh.rpc(protocol.MsgSnapshotReq, nil)
			if err != nil {
				errCh <- err
				return
			}
			sg, err := unpackSubGridBinary(d.Rect.W, d.Rect.H, d.Edges, resp)
			if err != nil {
				errCh <- err
				return
			}
			grids[idx] = sg
		}(i, w, dom)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return nil, err
		}
	}
	return plan.Gather(grids), nil
}

func (t *TCPTransport) GatherRender(ctx context.Context) ([]float32, []uint8, error) {
	t.mu.Lock()
	plan := t.plan
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	total := plan.GlobalW * plan.GlobalH
	eta := make([]float32, total)
	solid := make([]uint8, total)

	errCh := make(chan error, len(workers))
	var wg sync.WaitGroup
	for i, w := range workers {
		dom := plan.Domains[i]
		wg.Add(1)
		go func(wh *tcpWorkerHandle, d partition.Subdomain) {
			defer wg.Done()
			_, resp, err := wh.rpc(protocol.MsgRenderReq, nil)
			if err != nil {
				errCh <- err
				return
			}
			n := d.Rect.W * d.Rect.H
			if len(resp) != n*4+n {
				errCh <- fmt.Errorf("render tile size mismatch")
				return
			}
			offS := n * 4
			idxIn := 0
			for y := 0; y < d.Rect.H; y++ {
				gRow := (d.Rect.Y0 + y) * plan.GlobalW
				for x := 0; x < d.Rect.W; x++ {
					gIdx := gRow + d.Rect.X0 + x
					eta[gIdx] = math.Float32frombits(binary.LittleEndian.Uint32(resp[idxIn*4 : (idxIn+1)*4]))
					solid[gIdx] = resp[offS+idxIn]
					idxIn++
				}
			}
		}(w, dom)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return nil, nil, err
		}
	}
	return eta, solid, nil
}

func (t *TCPTransport) ApplySplash(ctx context.Context, gx, gy, radius, amplitude float64) error {
	t.mu.Lock()
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	payload, _ := json.Marshal(wireSplashReq{GX: gx, GY: gy, Radius: radius, Amplitude: amplitude})
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for _, w := range workers {
		wg.Add(1)
		go func(wh *tcpWorkerHandle) {
			defer wg.Done()
			if _, _, err := wh.rpc(protocol.MsgSplash, payload); err != nil {
				errCh <- err
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return t.syncAllHalos(workers)
}

func (t *TCPTransport) PaintObstacle(ctx context.Context, gx, gy, radius float64, solidVal uint8) error {
	t.mu.Lock()
	workers := append([]*tcpWorkerHandle(nil), t.workers...)
	t.mu.Unlock()

	payload, _ := json.Marshal(wireObstacleReq{GX: gx, GY: gy, Radius: radius, Solid: solidVal})
	var wg sync.WaitGroup
	errCh := make(chan error, len(workers))
	for _, w := range workers {
		wg.Add(1)
		go func(wh *tcpWorkerHandle) {
			defer wg.Done()
			if _, _, err := wh.rpc(protocol.MsgObstacle, payload); err != nil {
				errCh <- err
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return t.syncAllHalos(workers)
}

func (t *TCPTransport) Close() error {
	t.mu.Lock()
	workers := t.workers
	t.workers = nil
	t.mu.Unlock()

	for _, w := range workers {
		w.close()
	}
	return nil
}
