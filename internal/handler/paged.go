package handler

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sync"
)

// pagedTable holds one table's rows for an export.
//
// Decoded rows are maps, about 50 times the size of their gzipped JSON: one
// day of a machine logging 140 values every few seconds needed almost 3 GB
// and killed the Lambda. So the pages are kept as gzipped JSON and decoded
// one at a time, each time the rows are walked.
type pagedTable struct {
	Schema string
	Table  string
	Count  int

	pages [][]byte         // gzipped JSON arrays
	rows  []map[string]any // inline rows and IN queries, already decoded
}

func (p *pagedTable) addPage(raw []byte) (int, error) {
	var items []json.RawMessage
	if err := json.Unmarshal(raw, &items); err != nil {
		return 0, fmt.Errorf("failed to parse page: %w", err)
	}
	if len(items) == 0 {
		return 0, nil
	}

	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if _, err := zw.Write(raw); err != nil {
		return 0, err
	}
	if err := zw.Close(); err != nil {
		return 0, err
	}
	p.pages = append(p.pages, bytes.Clone(buf.Bytes()))
	p.Count += len(items)
	return len(items), nil
}

// eachPage walks the rows in order, a page at a time.
func (p *pagedTable) eachPage(fn func(rows []map[string]any) error) error {
	if len(p.rows) > 0 {
		return fn(p.rows)
	}
	for _, page := range p.pages {
		zr, err := gzip.NewReader(bytes.NewReader(page))
		if err != nil {
			return err
		}
		raw, err := io.ReadAll(zr)
		if err != nil {
			return err
		}
		var rows []map[string]any
		if err := json.Unmarshal(raw, &rows); err != nil {
			return err
		}
		if err := fn(rows); err != nil {
			return err
		}
	}
	return nil
}

// fetchPaged reads every requested table. Results keep the request's order.
func (h *DownloadHandler) fetchPaged(ctx context.Context, req *DownloadRequest) ([]*pagedTable, error) {
	batchSize := req.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	concurrency := req.Concurrency
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	sem := make(chan struct{}, concurrency)

	out := make([]*pagedTable, len(req.Tables))
	errs := make([]error, len(req.Tables))
	var wg sync.WaitGroup
	for i, cfg := range req.Tables {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t := &pagedTable{Schema: cfg.Schema, Table: cfg.Table}
			out[i] = t
			if len(cfg.Rows) > 0 || (cfg.InColumn != "" && len(cfg.InValues) > 0) {
				t.rows, errs[i] = h.processTable(ctx, cfg, batchSize, sem)
				t.Count = len(t.rows)
				return
			}
			errs[i] = h.forEachPage(ctx, cfg, t.addPage)
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			name := req.Tables[i].Table
			if s := req.Tables[i].Schema; s != "" {
				name = s + "." + name
			}
			h.logger.Errorw("Failed to fetch table", "table", name, "error", err)
			return nil, fmt.Errorf("table %s: %w", name, err)
		}
	}
	return out, nil
}
