package handler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/xuri/excelize/v2"
	"go.uber.org/zap"

	"godownload/internal/config"
	"godownload/internal/supabase"
)

func shapeRow(table, dev string, i int, start time.Time) map[string]any {
	row := map[string]any{"id": i + 1, "kind": "event", "energy": nil, "limits": nil, "output": nil,
		"lot_id": "73d89f26-43cc-407f-a7fe-8c5d50d1856d", "metric_a": nil, "metric_b": nil, "metric_c": nil,
		"device_id": dev, "entity_id": dev, "tenant_id": "0e1cd49c", "machine_id": "211b4c78",
		"resolution": "event", "readings": nil,
		"created_at": start.Add(time.Duration(i) * 1700 * time.Millisecond).Format("2006-01-02T15:04:05.999-07:00")}
	switch {
	case table == "raw_metrics":
		r := map[string]any{}
		for k := 0; k < 100; k++ {
			r[fmt.Sprintf("d%d", k)] = (i*7 + k*13) % 5000
		}
		for k := 0; k < 41; k++ {
			r[fmt.Sprintf("w%d", 500+k)] = fmt.Sprintf("%.4f", float64((i*3+k*17)%90000)/100)
		}
		row["readings"] = r
		row["status"] = map[string]any{"ts": start.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)}
	case dev == "dev-1":
		row["readings"] = map[string]any{"s1": i % 900, "s2": float64(i%800) + 0.5, "s3": 564}
		row["status"] = map[string]any{"source": "nk2/4u/fibre_sensor"}
	default:
		e := map[string]any{}
		for k := 0; k < 27; k++ {
			e[fmt.Sprintf("e_%d_kwh", k)] = float64(i*k) / 100
		}
		row["energy"] = e
		row["status"] = map[string]any{"rssi": 0, "net_mode": "lan", "uptime_s": 222034 + i}
	}
	return row
}

func fakeSupabase(counts map[string]int, uploaded *[]byte) *httptest.Server {
	start := time.Date(2026, 12, 21, 18, 43, 0, 0, time.FixedZone("", 8*3600))
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/storage/v1/object/sign/") {
			_, _ = w.Write([]byte(`{"signedURL":"/x"}`))
			return
		}
		if strings.HasPrefix(r.URL.Path, "/storage/") {
			b, _ := io.ReadAll(r.Body)
			*uploaded = b
			return
		}
		q := r.URL.Query()
		table := strings.TrimPrefix(r.URL.Path, "/rest/v1/")
		rows := []map[string]any{}
		switch table {
		case "device_list":
			for i := 0; i < 6; i++ {
				rows = append(rows, map[string]any{"id": fmt.Sprintf("dev-%d", i), "name": fmt.Sprintf("Device %d", i)})
			}
		case "machine_list":
			rows = append(rows, map[string]any{"id": "211b4c78", "name": "NK-3"})
		case "lot":
			rows = append(rows, map[string]any{"id": "73d89f26-43cc-407f-a7fe-8c5d50d1856d", "lot_number": 360})
		case "raw_metrics", "metrics":
			dev := strings.TrimPrefix(q.Get("device_id"), "eq.")
			off, _ := strconv.Atoi(q.Get("offset"))
			lim, _ := strconv.Atoi(q.Get("limit"))
			for i := off; i < counts[table+"/"+dev] && len(rows) < min(lim, 1000); i++ {
				rows = append(rows, shapeRow(table, dev, i, start))
			}
		}
		_ = json.NewEncoder(w).Encode(rows)
	}))
}

var lot360 = map[string]int{"raw_metrics/dev-0": 23500, "metrics/dev-1": 18500, "metrics/dev-2": 4800,
	"metrics/dev-3": 4800, "metrics/dev-4": 4800, "metrics/dev-5": 4800}

func runExport(t *testing.T, counts map[string]int, req *ExportRequest) []byte {
	var up []byte
	srv := fakeSupabase(counts, &up)
	defer srv.Close()
	cfg := &config.Config{SupabaseURL: srv.URL, S3Bucket: "godownload", S3ExpiryHours: 24}
	for _, tb := range []string{"raw_metrics", "metrics"} {
		for _, c := range []string{"readings", "output", "status", "energy"} {
			cfg.FlattenJSONB = append(cfg.FlattenJSONB, config.FlattenJSONBConfig{Schema: "analytics", Table: tb, Column: c})
		}
		for _, c := range []string{"tenant_id", "entity_id", "limits"} {
			cfg.HiddenColumns = append(cfg.HiddenColumns, config.HiddenColumn{Schema: "analytics", Table: tb, Column: c})
		}
		for _, m := range [][3]string{{"device_id", "device_list", "name"}, {"machine_id", "machine_list", "name"}, {"lot_id", "lot", "lot_number"}} {
			cfg.JoinMappings = append(cfg.JoinMappings, config.JoinMapping{Schema: "analytics", Table: tb, Column: m[0],
				ForeignSchema: "production", ForeignTable: m[1], ForeignKey: "id", DisplayColumn: m[2],
				OutputName: strings.TrimSuffix(m[0], "_id") + "_name"})
		}
	}
	for _, tb := range []string{"raw_metrics", "metrics"} {
		for i := 0; i < 6; i++ {
			req.Tables = append(req.Tables, TableConfig{Schema: "analytics", Table: tb,
				Filters: map[string]any{"device_id": fmt.Sprintf("dev-%d", i)},
				OrderBy: []OrderConfig{{Column: "created_at", Ascending: true}}})
		}
	}
	log := zap.NewNop().Sugar()
	cl := supabase.NewClient(srv.URL, "k")
	dh := &DownloadHandler{client: cl, config: cfg, transformer: NewDataTransformer(cl, cfg, log), logger: log}
	eh := NewExportHandler(dh, log)
	res, err := eh.ProcessExport(t.Context(), req, "u")
	if err != nil {
		t.Fatal(err)
	}
	if int(res.FileSize) != len(up) || len(up) == 0 {
		t.Fatalf("uploaded %d bytes, reported %d", len(up), res.FileSize)
	}
	return up
}

// Manual: BIG_EXPORT=out.xlsx go test -run TestBigExport -v ./internal/handler
func TestBigExport(t *testing.T) {
	out := os.Getenv("BIG_EXPORT")
	if out == "" {
		t.Skip("set BIG_EXPORT")
	}
	scale := 1
	if s, _ := strconv.Atoi(os.Getenv("SCALE")); s > 0 {
		scale = s
	}
	counts := map[string]int{}
	for k, v := range lot360 {
		counts[k] = v * scale
	}
	if os.Getenv("SMALL") != "" {
		for k, v := range counts {
			counts[k] = v / 10
		}
	}
	t0 := time.Now()
	b := runExport(t, counts, &ExportRequest{FileName: "x.xlsx", GroupBy: "device_id", IsFiveMin: os.Getenv("FIVE") != "",
		HeaderMap: map[string]string{"d1": "速度", "w500": "温度"}})
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	t.Logf("size=%.1fMB time=%s peakRSS=%dMB cpu=%ds", float64(len(b))/1e6, time.Since(t0), ru.Maxrss/1024, ru.Utime.Sec)
	_ = os.WriteFile(out, b, 0o644)
}

func openExport(t *testing.T, b []byte) *excelize.File {
	t.Helper()
	f, err := excelize.OpenReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func sheetRows(t *testing.T, f *excelize.File, sheet string) (header map[string]int, rows [][]string) {
	t.Helper()
	all, err := f.GetRows(sheet)
	if err != nil {
		t.Fatal(err)
	}
	header = make(map[string]int)
	for i, h := range all[0] {
		header[h] = i
	}
	return header, all[1:]
}

func TestExportPagesAndColumns(t *testing.T) {
	f := openExport(t, runExport(t, map[string]int{"raw_metrics/dev-0": 2300, "metrics/dev-1": 3, "metrics/dev-0": 2},
		&ExportRequest{FileName: "x.xlsx", GroupBy: "device_id", HeaderMap: map[string]string{"d1": "速度"},
			ColumnDecimals: map[string]int{"d1": 2}}))

	if got := fmt.Sprint(f.GetSheetList()); got != "[Device 0 Device 0_1 Device 1]" {
		t.Fatalf("sheets %s", got)
	}
	h, rows := sheetRows(t, f, "Device 0")
	if len(rows) != 2300 {
		t.Fatalf("got %d rows, want 2300", len(rows))
	}
	for i, r := range rows {
		if r[h["id"]] != strconv.Itoa(i+1) {
			t.Fatalf("row %d has id %s", i, r[h["id"]])
		}
	}
	// (0*7 + 1*13) = 13 → 0.13, (7 + 13) = 20 → 0.20
	if a, b := rows[0][h["速度"]], rows[1][h["速度"]]; a != "0.13" || b != "0.20" {
		t.Errorf("decimals: %q %q", a, b)
	}
	if rows[0][h["lot_name"]] != "360" || rows[0][h["machine_name"]] != "NK-3" {
		t.Errorf("joined names missing: %v", rows[0])
	}
	for _, gone := range []string{"device_id", "device_name", "tenant_id", "readings"} {
		if _, ok := h[gone]; ok {
			t.Errorf("column %s should not be in the sheet", gone)
		}
	}
}

func TestExportThin(t *testing.T) {
	start := time.Date(2026, 12, 21, 18, 43, 0, 0, time.FixedZone("", 8*3600)) // a row every 1.7 s
	idle := []ThinRange{{From: start.Add(10 * time.Minute), To: start.Add(20 * time.Minute)},
		{From: start.Add(15 * time.Minute), To: start.Add(30 * time.Minute)}}
	inside := 0
	for i := 0; i < 1500; i++ {
		if at := time.Duration(i) * 1700 * time.Millisecond; at >= 10*time.Minute && at < 30*time.Minute {
			inside++
		}
	}
	for every, kept := range map[int]int{0: 0, 60: 20} {
		f := openExport(t, runExport(t, map[string]int{"raw_metrics/dev-0": 1500},
			&ExportRequest{GroupBy: "device_id", Thin: &ThinConfig{Ranges: idle, EverySeconds: every}}))
		_, rows := sheetRows(t, f, "Device 0")
		if want := 1500 - inside + kept; len(rows) != want {
			t.Errorf("every %d s: got %d rows, want %d", every, len(rows), want)
		}
	}
}

func TestExportNoData(t *testing.T) {
	f := openExport(t, runExport(t, nil, &ExportRequest{GroupBy: "device_id"}))
	if v, _ := f.GetCellValue(f.GetSheetName(0), "A1"); v != "No data" {
		t.Errorf("A1 = %q", v)
	}
}

func TestExportSheetLayout(t *testing.T) {
	req := &ExportRequest{ColumnDecimals: map[string]int{"v": 1}, Tables: []TableConfig{{Table: "t", SheetName: "Runs",
		Columns: []string{"v"}, HideColumns: []string{"b"}, Rows: []map[string]any{{"a": "x", "b": 1.0, "v": 25.0}, {"a": "y"}}}}}
	f := openExport(t, runExport(t, map[string]int{}, req))
	h, rows := sheetRows(t, f, "Runs")
	if h["v"] != 0 || h["a"] != 1 || len(h) != 2 || len(rows) != 2 || rows[0][0] != "2.5" || rows[1][1] != "y" {
		t.Errorf("header %v rows %v", h, rows)
	}
}
