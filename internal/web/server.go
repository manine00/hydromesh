package web

import (
	"context"
	"embed"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io/fs"
	"math"
	"net/http"
	"runtime"
	"sync"
	"time"

	"hydromesh/internal/bench"
	"hydromesh/internal/cluster"
	"hydromesh/internal/partition"
	"hydromesh/internal/physics"
)

//go:embed static/*
var staticFS embed.FS

// Server serves the HydroMesh live web dashboard and JSON/binary control API.
type Server struct {
	coord *cluster.Coordinator

	mu           sync.Mutex
	running      bool
	stepsPerTick int
	targetFPS    int
	workerBinary string
	extWorkers   []string

	// Benchmark job state
	benchMu      sync.Mutex
	benchRunning bool
	benchDone    int
	benchTotal   int
	benchPartial []bench.Point
	benchReport  *bench.Report
	benchErr     string
	benchCancel  context.CancelFunc

	stopCh chan struct{}
}

func NewServer(coord *cluster.Coordinator, workerBinary string, extWorkers []string) *Server {
	return &Server{
		coord:        coord,
		running:      true,
		stepsPerTick: 2,
		targetFPS:    30,
		workerBinary: workerBinary,
		extWorkers:   extWorkers,
		stopCh:       make(chan struct{}),
	}
}

// StartLoop runs the continuous background simulation ticker.
func (s *Server) StartLoop(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stopCh:
				return
			default:
			}

			s.mu.Lock()
			run := s.running
			steps := s.stepsPerTick
			fps := s.targetFPS
			s.mu.Unlock()

			s.benchMu.Lock()
			benchActive := s.benchRunning
			s.benchMu.Unlock()

			if !run || benchActive {
				time.Sleep(40 * time.Millisecond)
				continue
			}

			t0 := time.Now()
			if _, err := s.coord.StepBatch(ctx, steps, true); err != nil {
				time.Sleep(50 * time.Millisecond)
			}

			if fps > 0 {
				frameBudget := time.Second / time.Duration(fps)
				if elapsed := time.Since(t0); elapsed < frameBudget {
					time.Sleep(frameBudget - elapsed)
				}
			}
		}
	}()
}

func (s *Server) Close() {
	select {
	case <-s.stopCh:
	default:
		close(s.stopCh)
	}
}

// Handler returns the root HTTP handler for the dashboard and API.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	sub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(sub))
	mux.Handle("/", fileServer)

	mux.HandleFunc("/api/state", s.handleState)
	mux.HandleFunc("/api/frame", s.handleFrame)
	mux.HandleFunc("/api/sim/toggle", s.handleToggle)
	mux.HandleFunc("/api/sim/step", s.handleSingleStep)
	mux.HandleFunc("/api/sim/reset", s.handleReset)
	mux.HandleFunc("/api/sim/speed", s.handleSpeed)
	mux.HandleFunc("/api/cluster/reconfigure", s.handleReconfigure)
	mux.HandleFunc("/api/cluster/net", s.handleUpdateNet)
	mux.HandleFunc("/api/cluster/params", s.handleUpdateParams)
	mux.HandleFunc("/api/interact/splash", s.handleSplash)
	mux.HandleFunc("/api/interact/obstacle", s.handleObstacle)
	mux.HandleFunc("/api/bench/start", s.handleBenchStart)
	mux.HandleFunc("/api/bench/status", s.handleBenchStatus)
	mux.HandleFunc("/api/bench/cancel", s.handleBenchCancel)

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) handleState(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	running := s.running
	stepsPerTick := s.stepsPerTick
	targetFPS := s.targetFPS
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"running":      running,
		"stepsPerTick": stepsPerTick,
		"targetFps":    targetFPS,
		"numCpu":       runtime.NumCPU(),
		"status":       s.coord.Status(),
	})
}

// handleFrame returns a single compact binary frame:
// [4B gridW LE][4B gridH LE][8B step LE][4B metaLen LE][metaJSON][W*H float32 eta LE][W*H uint8 solid]
func (s *Server) handleFrame(w http.ResponseWriter, r *http.Request) {
	eta, solid, gw, gh, step, plan, err := s.coord.GatherRender(r.Context())
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	st := s.coord.Status()

	s.mu.Lock()
	running := s.running
	s.mu.Unlock()

	meta := map[string]any{
		"running":       running,
		"step":          step,
		"plan":          plan,
		"nodeAddresses": st.NodeAddresses,
		"repartitions":  st.Repartitions,
		"lastTelemetry": st.LastTelemetry,
		"config":        st.Config,
	}
	metaBytes, _ := json.Marshal(meta)

	n := gw * gh
	totalLen := 20 + len(metaBytes) + n*4 + n
	buf := make([]byte, totalLen)
	binary.LittleEndian.PutUint32(buf[0:4], uint32(gw))
	binary.LittleEndian.PutUint32(buf[4:8], uint32(gh))
	binary.LittleEndian.PutUint64(buf[8:16], step)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(metaBytes)))
	copy(buf[20:20+len(metaBytes)], metaBytes)

	offEta := 20 + len(metaBytes)
	for i, v := range eta {
		binary.LittleEndian.PutUint32(buf[offEta+i*4:offEta+(i+1)*4], math.Float32bits(v))
	}
	copy(buf[offEta+n*4:], solid)

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(buf)
}

func (s *Server) handleToggle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Running *bool `json:"running"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)

	s.mu.Lock()
	if req.Running != nil {
		s.running = *req.Running
	} else {
		s.running = !s.running
	}
	nowRunning := s.running
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{"running": nowRunning})
}

func (s *Server) handleSingleStep(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	tel, err := s.coord.Step(r.Context(), true)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, tel)
}

func (s *Server) handleReset(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Preset physics.PresetName `json:"preset"`
	}
	_ = json.NewDecoder(r.Body).Decode(&req)
	if err := s.coord.Reset(r.Context(), req.Preset); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.coord.Status())
}

func (s *Server) handleSpeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		StepsPerTick int `json:"stepsPerTick"`
		TargetFPS    int `json:"targetFps"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.mu.Lock()
	if req.StepsPerTick >= 1 && req.StepsPerTick <= 20 {
		s.stepsPerTick = req.StepsPerTick
	}
	if req.TargetFPS >= 0 && req.TargetFPS <= 120 {
		s.targetFPS = req.TargetFPS
	}
	s.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleReconfigure(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		GridW       int                   `json:"gridW"`
		GridH       int                   `json:"gridH"`
		NodeCount   int                   `json:"nodeCount"`
		Partition   partition.Strategy    `json:"partition"`
		Transport   cluster.TransportMode `json:"transport"`
		Preset      physics.PresetName    `json:"preset"`
		Precision   physics.Precision     `json:"precision"`
		OverlapHalo *bool                 `json:"overlapHalo"`
		BatchSize   int                   `json:"batchSize"`
		Reset       bool                  `json:"reset"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	cur := s.coord.Status().Config
	next := cur
	if req.GridW > 0 {
		next.GridW = req.GridW
	}
	if req.GridH > 0 {
		next.GridH = req.GridH
	}
	if req.NodeCount > 0 {
		next.NodeCount = req.NodeCount
	}
	if req.Partition != "" {
		next.Partition = req.Partition
	}
	if req.Transport != "" {
		next.Transport = req.Transport
	}
	if req.Preset != "" {
		next.Preset = req.Preset
	}
	if req.Precision != "" {
		next.Precision = physics.NormalizePrecision(req.Precision)
	}
	if req.OverlapHalo != nil {
		next.OverlapHalo = *req.OverlapHalo
	}
	if req.BatchSize > 0 {
		next.BatchSize = req.BatchSize
	}
	next.WorkerBinary = s.workerBinary
	next.ExternalWorkers = s.extWorkers

	if err := s.coord.Reconfigure(r.Context(), next, req.Reset); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.coord.Status())
}

func (s *Server) handleUpdateNet(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var netCfg cluster.NetConfig
	if err := json.NewDecoder(r.Body).Decode(&netCfg); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.coord.UpdateNet(netCfg)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "net": netCfg})
}

func (s *Server) handleUpdateParams(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var params physics.Params
	if err := json.NewDecoder(r.Body).Decode(&params); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if params.Dt <= 0 || params.Dt > 0.12 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "dt must be in (0, 0.12]"})
		return
	}
	s.coord.UpdateParams(params)
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "params": params})
}

func (s *Server) handleSplash(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		X         float64 `json:"x"`
		Y         float64 `json:"y"`
		Radius    float64 `json:"radius"`
		Amplitude float64 `json:"amplitude"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Radius <= 0 {
		req.Radius = 6
	}
	if req.Amplitude == 0 {
		req.Amplitude = 1.2
	}
	if err := s.coord.ApplySplash(r.Context(), req.X, req.Y, req.Radius, req.Amplitude); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleObstacle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		X      float64 `json:"x"`
		Y      float64 `json:"y"`
		Radius float64 `json:"radius"`
		Solid  uint8   `json:"solid"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.Radius <= 0 {
		req.Radius = 5
	}
	if err := s.coord.PaintObstacle(r.Context(), req.X, req.Y, req.Radius, req.Solid); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (s *Server) handleBenchStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	var raw struct {
		bench.Config
		OverlapHaloPtr *bool `json:"overlapHalo"`
	}
	if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	req := raw.Config
	if raw.OverlapHaloPtr != nil {
		req.OverlapHalo = *raw.OverlapHaloPtr
	} else {
		req.OverlapHalo = true
	}
	if req.Suite == "" {
		req.Suite = bench.SuiteStrong
	}
	def := bench.DefaultConfig(req.Suite)
	if req.GridW <= 0 {
		req.GridW = def.GridW
	}
	if req.GridH <= 0 {
		req.GridH = def.GridH
	}
	if req.Steps <= 0 {
		req.Steps = def.Steps
	}
	if req.WarmupSteps <= 0 {
		req.WarmupSteps = def.WarmupSteps
	}
	if len(req.NodeCounts) == 0 {
		req.NodeCounts = def.NodeCounts
	}
	if req.Partition == "" {
		req.Partition = def.Partition
	}
	if req.Transport == "" {
		req.Transport = def.Transport
	}
	req.Precision = physics.NormalizePrecision(req.Precision)
	if req.BatchSize <= 0 {
		req.BatchSize = def.BatchSize
	}
	req.WorkerBinary = s.workerBinary
	req.ExternalWorkers = s.extWorkers

	s.benchMu.Lock()
	if s.benchRunning {
		s.benchMu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "benchmark already running"})
		return
	}
	bCtx, cancel := context.WithCancel(context.Background())
	s.benchRunning = true
	s.benchDone = 0
	s.benchTotal = len(req.NodeCounts)
	s.benchPartial = nil
	s.benchReport = nil
	s.benchErr = ""
	s.benchCancel = cancel
	s.benchMu.Unlock()

	go func() {
		rep, err := bench.Run(bCtx, req, func(done, total int, pt bench.Point) {
			s.benchMu.Lock()
			s.benchDone = done
			s.benchTotal = total
			s.benchPartial = append(s.benchPartial, pt)
			s.benchMu.Unlock()
		})
		s.benchMu.Lock()
		s.benchRunning = false
		s.benchCancel = nil
		if err != nil {
			s.benchErr = err.Error()
		} else {
			s.benchReport = rep
		}
		s.benchMu.Unlock()
	}()

	writeJSON(w, http.StatusAccepted, map[string]any{"started": true, "suite": req.Suite})
}

func (s *Server) handleBenchStatus(w http.ResponseWriter, r *http.Request) {
	s.benchMu.Lock()
	defer s.benchMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"running": s.benchRunning,
		"done":    s.benchDone,
		"total":   s.benchTotal,
		"partial": s.benchPartial,
		"report":  s.benchReport,
		"error":   s.benchErr,
	})
}

func (s *Server) handleBenchCancel(w http.ResponseWriter, r *http.Request) {
	s.benchMu.Lock()
	if s.benchCancel != nil {
		s.benchCancel()
	}
	s.benchMu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{"cancelled": true})
}

// ListenAndServe starts the HTTP server on addr.
func (s *Server) ListenAndServe(addr string) error {
	fmt.Printf("HydroMesh dashboard listening on http://%s\n", addr)
	return http.ListenAndServe(addr, s.Handler())
}
