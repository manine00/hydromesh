package web

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"hydromesh/internal/cluster"
)

func TestWebAPIEndpointsAndBinaryFrame(t *testing.T) {
	ctx := context.Background()
	cfg := cluster.DefaultClusterConfig()
	cfg.GridW = 64
	cfg.GridH = 64
	cfg.NodeCount = 2

	coord, err := cluster.NewCoordinator(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer coord.Close()

	srv := NewServer(coord, "", nil)
	defer srv.Close()
	h := srv.Handler()

	// 1. Check /api/state
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/state", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/state returned %d", rec.Code)
	}

	// 2. Step +1 via API
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/sim/step", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/sim/step returned %d: %s", rec.Code, rec.Body.String())
	}

	// 3. Dynamically resize from 2 -> 6 nodes via API
	body, _ := json.Marshal(map[string]any{"nodeCount": 6, "partition": "2d"})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/cluster/reconfigure", bytes.NewReader(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/cluster/reconfigure returned %d: %s", rec.Code, rec.Body.String())
	}
	var st cluster.StatusSnapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
		t.Fatalf("unmarshal reconfigure response: %v", err)
	}
	if st.Plan.NodeCount != 6 || st.Repartitions != 1 {
		t.Fatalf("expected 6 nodes & 1 repartition, got %d nodes & %d repartitions", st.Plan.NodeCount, st.Repartitions)
	}

	// 4. Fetch compact binary /api/frame and validate header + payload size
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/frame", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/frame returned %d", rec.Code)
	}
	raw := rec.Body.Bytes()
	if len(raw) < 20 {
		t.Fatalf("binary frame too short: %d", len(raw))
	}
	gw := int(binary.LittleEndian.Uint32(raw[0:4]))
	gh := int(binary.LittleEndian.Uint32(raw[4:8]))
	metaLen := int(binary.LittleEndian.Uint32(raw[16:20]))
	wantLen := 20 + metaLen + gw*gh*4 + gw*gh
	if gw != 64 || gh != 64 || len(raw) != wantLen {
		t.Fatalf("binary frame mismatch: %dx%d len=%d want=%d", gw, gh, len(raw), wantLen)
	}

	// 5. Verify embedded index.html is served at /
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("HydroMesh")) {
		t.Fatalf("GET / failed: code=%d", rec.Code)
	}
}
