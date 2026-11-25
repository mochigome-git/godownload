package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"go.uber.org/zap"

	"godownload/internal/supabase"
)

// Fake PostgREST: 2,500 rows, every response capped at 1000 like Supabase.
func TestBatchQueryPagesPastMaxRows(t *testing.T) {
	const total, maxRows = 2500, 1000
	var mu sync.Mutex
	var sawIDOrder bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		mu.Lock()
		if o := q.Get("order"); o != "" && (o == "created_at.asc,id.asc" || o == "id.asc") {
			sawIDOrder = true
		}
		mu.Unlock()
		off, _ := strconv.Atoi(q.Get("offset"))
		lim, _ := strconv.Atoi(q.Get("limit"))
		if lim == 0 || lim > maxRows {
			lim = maxRows
		}
		rows := []map[string]any{}
		for i := off; i < total && len(rows) < lim; i++ {
			rows = append(rows, map[string]any{"id": i})
		}
		_ = json.NewEncoder(w).Encode(rows)
	}))
	defer srv.Close()

	h := &DownloadHandler{client: supabase.NewClient(srv.URL, "k"), logger: zap.NewNop().Sugar()}
	cfg := TableConfig{Schema: "analytics", Table: "raw_metrics", InColumn: "device_id",
		OrderBy: []OrderConfig{{Column: "created_at", Ascending: true}}}

	got, err := h.executeBatchQuery(t.Context(), cfg, []any{"dev-1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != total {
		t.Fatalf("got %d rows, want %d", len(got), total)
	}
	seen := map[float64]bool{}
	for _, r := range got {
		id := r["id"].(float64)
		if seen[id] {
			t.Fatalf("duplicate row id %v", id)
		}
		seen[id] = true
	}
	if !sawIDOrder {
		t.Fatalf("expected id tie-breaker in order")
	}

	cfg.Limit = 1200
	got, err = h.executeBatchQuery(t.Context(), cfg, []any{"dev-1"})
	if err != nil || len(got) != 1200 {
		t.Fatalf("limit: got %d rows, err %v; want 1200", len(got), err)
	}
}
