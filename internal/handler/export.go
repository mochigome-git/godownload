package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"godownload/internal/config"
	"godownload/internal/supabase"

	"github.com/xuri/excelize/v2"
	"go.uber.org/zap"
)

// ExportRequest represents the request for Excel export
type ExportRequest struct {
	Tables      []TableConfig     `json:"tables"`
	FileName    string            `json:"file_name,omitempty"`
	HeaderMap   map[string]string `json:"header_map,omitempty"`
	IsFiveMin   bool              `json:"is_five_min,omitempty"`
	BatchSize   int               `json:"batch_size,omitempty"`
	Concurrency int               `json:"concurrency,omitempty"`
	GroupBy     string            `json:"group_by,omitempty"`
	// DecimalsMap: column key → PLC decimal places. Numeric cells in those
	// columns are written as value / 10^n (38600 with 2 → 386). Keys are the
	// raw column keys, the same ones header_map uses.
	DecimalsMap map[string]int `json:"decimals_map,omitempty"`
	// ColumnDecimals: the same shift, and the cell also shows that many
	// places. A new name on purpose: a service that doesn't know it leaves
	// the values alone and doesn't answer decimals_applied, so the caller
	// can tell whether the shift is still its job.
	ColumnDecimals map[string]int `json:"column_decimals,omitempty"`
	// Thin leaves out rows inside time ranges (idle time).
	Thin *ThinConfig `json:"thin,omitempty"`
}

// columnMaps carries the per-column header names and decimal shifts.
type columnMaps struct {
	headers      map[string]string
	decimals     map[string]int
	showDecimals bool
}

// ExportResponse contains the file information and signed URL
type ExportResponse struct {
	FileName    string `json:"file_name"`
	FilePath    string `json:"file_path"`
	SignedURL   string `json:"signed_url"`
	ExpiresIn   int    `json:"expires_in"` // Hours
	ContentType string `json:"content_type"`
	FileSize    int64  `json:"file_size"`

	DecimalsApplied bool `json:"decimals_applied,omitempty"` // column_decimals was used
	ThinApplied     bool `json:"thin_applied,omitempty"`     // thin was used
	RowsLeftOut     int  `json:"rows_left_out,omitempty"`
}

// ExportHandler handles Excel export operations
type ExportHandler struct {
	downloadHandler *DownloadHandler
	supabaseClient  *supabase.Client
	config          *config.Config
	logger          *zap.SugaredLogger
	timezone        *time.Location // Timezone for display
}

// NewExportHandler creates a new export handler
func NewExportHandler(downloadHandler *DownloadHandler, logger *zap.SugaredLogger) *ExportHandler {
	// Load timezone - default to UTC+8 (Asia/Kuala_Lumpur) or configure as needed
	tz, err := time.LoadLocation("Asia/Kuala_Lumpur")
	if err != nil {
		logger.Warnw("Failed to load timezone, using UTC", "error", err)
		tz = time.UTC
	}

	downloadHandler.transformer.rejectLabelsOn = true

	return &ExportHandler{
		downloadHandler: downloadHandler,
		supabaseClient:  downloadHandler.client,
		config:          downloadHandler.config,
		logger:          logger,
		timezone:        tz,
	}
}

// ProcessExport downloads data, converts to Excel, uploads to S3, and returns signed URL
func (h *ExportHandler) ProcessExport(ctx context.Context, req *ExportRequest, userID string) (*ExportResponse, error) {
	h.logger.Infow("Starting Excel export",
		"user_id", userID,
		"tables_count", len(req.Tables),
		"group_by", req.GroupBy,
		"has_header_map", len(req.HeaderMap) > 0,
		"has_decimals_map", len(req.DecimalsMap) > 0,
		"is_five_min", req.IsFiveMin,
	)

	downloadReq := &DownloadRequest{
		Tables:      req.Tables,
		IsFiveMin:   false,
		BatchSize:   req.BatchSize,
		Concurrency: req.Concurrency,
	}

	cols := columnMaps{headers: req.HeaderMap, decimals: req.DecimalsMap}
	if len(req.ColumnDecimals) > 0 {
		cols.decimals = req.ColumnDecimals
		cols.showDecimals = true
	}

	var excelData []byte
	var err error
	leftOut := 0
	bySheet := usesSheetLayout(req.Tables)
	if bySheet {
		downloadResp, fetchErr := h.downloadHandler.ProcessDownloadRaw(ctx, downloadReq, userID)
		if fetchErr != nil {
			return nil, fmt.Errorf("failed to download data: %w", fetchErr)
		}
		excelData, err = h.convertToExcelBySheet(ctx, req.Tables, downloadResp.Tables, cols, req.IsFiveMin)
	} else {
		tables, fetchErr := h.downloadHandler.fetchPaged(ctx, downloadReq)
		if fetchErr != nil {
			return nil, fmt.Errorf("failed to download data: %w", fetchErr)
		}
		excelData, leftOut, err = h.convertPaged(ctx, tables, cols, req.GroupBy, req.IsFiveMin, req.Thin)
	}

	if err != nil {
		h.logger.Errorw("Failed to convert data to Excel",
			"user_id", userID,
			"error", err,
		)
		return nil, fmt.Errorf("failed to convert to Excel: %w", err)
	}

	fileName := req.FileName
	if fileName == "" {
		fileName = h.generateFileName(req.Tables)
	}
	if len(fileName) < 5 || fileName[len(fileName)-5:] != ".xlsx" {
		fileName += ".xlsx"
	}

	// Upload to Supabase Storage using service key (NOT JWT)
	storageHandler := NewStorageHandler(h.supabaseClient, h.config, h.logger)
	filePath, err := storageHandler.UploadFile(ctx, fileName, excelData, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
	if err != nil {
		h.logger.Errorw("Failed to upload file to storage",
			"user_id", userID,
			"file_name", fileName,
			"error", err,
		)
		return nil, fmt.Errorf("failed to upload file: %w", err)
	}

	// Generate signed URL with expiry (also uses service key)
	signedURL, err := storageHandler.GenerateSignedURL(ctx, filePath)
	if err != nil {
		h.logger.Errorw("Failed to generate signed URL",
			"user_id", userID,
			"file_path", filePath,
			"error", err,
		)
		return nil, fmt.Errorf("failed to generate signed URL: %w", err)
	}

	h.logger.Infow("Excel export completed and uploaded to storage",
		"user_id", userID,
		"file_name", fileName,
		"file_path", filePath,
		"file_size", len(excelData),
		"expires_in_hours", h.config.S3ExpiryHours,
	)

	return &ExportResponse{
		FileName:    fileName,
		FilePath:    filePath,
		SignedURL:   signedURL,
		ExpiresIn:   h.config.S3ExpiryHours,
		ContentType: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
		FileSize:    int64(len(excelData)),

		DecimalsApplied: cols.showDecimals,
		ThinApplied:     req.Thin != nil && !bySheet,
		RowsLeftOut:     leftOut,
	}, nil
}

// sheetGroup is what the first walk over a table learns about one sheet.
type sheetGroup struct {
	key     string
	count   int
	columns map[string]struct{}
	sample  []map[string]any // first rows, for the column widths
	sorted  bool
	lastAt  time.Time
	fiveMin *fiveMinGrouper
}

// convertPaged writes one sheet per table, or per groupBy value. Each table
// is walked twice, a page at a time: first to find the sheets and their
// columns, then to write them.
func (h *ExportHandler) convertPaged(
	ctx context.Context,
	tables []*pagedTable,
	cols columnMaps,
	groupBy string,
	isFiveMin bool,
	thin *ThinConfig,
) ([]byte, int, error) {
	f := excelize.NewFile()
	defer f.Close()

	w, err := newSheetWriter(h, f, cols)
	if err != nil {
		return nil, 0, err
	}
	leftOut := 0

	for i, table := range tables {
		if table.Count == 0 {
			continue
		}
		schema := table.Schema
		if schema == "" {
			schema = "public"
		}

		// walk hands over transformed rows with their group key
		walk := func(fn func(key string, row map[string]any) error) (int, error) {
			thinner := newThinner(thin)
			skipped := 0
			err := table.eachPage(func(rows []map[string]any) error {
				if thinner != nil {
					kept := make([]map[string]any, 0, len(rows))
					for _, row := range rows {
						if thinner.keep(row) {
							kept = append(kept, row)
						}
					}
					skipped += len(rows) - len(kept)
					rows = kept
				}
				mappings := h.downloadHandler.transformer.prepare(ctx, schema, table.Table, rows)
				for _, row := range rows {
					key := ""
					if groupBy != "" {
						key = groupKey(row, groupBy)
					}
					if err := fn(key, h.downloadHandler.transformer.transformRow(schema, table.Table, row, mappings)); err != nil {
						return err
					}
				}
				return nil
			})
			return skipped, err
		}

		groups := make(map[string]*sheetGroup)
		skipped, err := walk(func(key string, row map[string]any) error {
			g := groups[key]
			if g == nil {
				g = &sheetGroup{key: key, columns: make(map[string]struct{}), sorted: true}
				if isFiveMin {
					g.fiveMin = newFiveMinGrouper(FiveMinLast)
				}
				groups[key] = g
			}
			g.count++
			if g.fiveMin != nil {
				g.fiveMin.add(row)
				return nil
			}
			for k := range row {
				g.columns[k] = struct{}{}
			}
			if len(g.sample) < widthSampleRows {
				g.sample = append(g.sample, row)
			}
			if v, ok := row["created_at"]; ok {
				at := h.parseTime(v)
				if at.Before(g.lastAt) {
					g.sorted = false
				}
				g.lastAt = at
			}
			return nil
		})
		if err != nil {
			return nil, 0, err
		}
		leftOut += skipped

		// Sheet names
		exclude := ""
		names := make(map[string]string, len(groups))
		if groupBy == "" {
			name := table.Table
			if table.Schema != "" && table.Schema != "public" {
				name = table.Schema + "_" + table.Table
			}
			names[""] = name
		} else {
			names = h.resolveGroupNames(ctx, schema, table.Table, groupBy, groups)
			if exclude = h.getOutputNameForColumn(schema, table.Table, groupBy); exclude == "" {
				exclude = groupBy
			}
		}

		order := make([]*sheetGroup, 0, len(groups))
		for _, g := range groups {
			order = append(order, g)
		}
		sort.Slice(order, func(i, j int) bool {
			ni, nj := names[order[i].key], names[order[j].key]
			if ni != nj {
				return ni < nj
			}
			return order[i].key < order[j].key
		})

		h.logger.Infow("Writing table",
			"schema", schema, "table", table.Table, "rows", table.Count, "left_out", skipped, "sheets", len(order))

		for _, g := range order {
			if g.fiveMin != nil {
				rows := g.fiveMin.rows()
				if len(rows) == 0 {
					continue // no row had a usable created_at
				}
				if err := w.writeRows(names[g.key], rows, h.getColumnOrder(rows, exclude)); err != nil {
					return nil, 0, err
				}
				continue
			}

			delete(g.columns, exclude)
			columns := sortColumns(g.columns)

			if !g.sorted {
				rows := make([]map[string]any, 0, g.count)
				if _, err := walk(func(key string, row map[string]any) error {
					if key == g.key {
						rows = append(rows, row)
					}
					return nil
				}); err != nil {
					return nil, 0, err
				}
				h.sortByCreatedAt(rows)
				if err := w.writeRows(names[g.key], rows, columns); err != nil {
					return nil, 0, err
				}
				continue
			}

			if err := w.begin(names[g.key], columns, g.sample); err != nil {
				return nil, 0, err
			}
			if _, err := walk(func(key string, row map[string]any) error {
				if key != g.key {
					return nil
				}
				return w.row(row)
			}); err != nil {
				return nil, 0, err
			}
			if err := w.end(); err != nil {
				return nil, 0, err
			}
		}

		tables[i] = nil // written: free its pages
	}

	data, err := w.finish()
	return data, leftOut, err
}

func groupKey(row map[string]any, column string) string {
	if val, ok := row[column]; ok && val != nil {
		return fmt.Sprintf("%v", val)
	}
	return "unknown"
}

func (h *ExportHandler) getOutputNameForColumn(schema, table, column string) string {
	for _, m := range h.config.JoinMappings {
		if m.Schema == schema && m.Table == table && m.Column == column {
			return m.OutputName
		}
	}
	return ""
}

func (h *ExportHandler) resolveGroupNames(ctx context.Context, schema, table, groupBy string, groups map[string]*sheetGroup) map[string]string {
	names := make(map[string]string)

	for key := range groups {
		names[key] = key
	}

	var mapping *config.JoinMapping
	for i := range h.config.JoinMappings {
		m := &h.config.JoinMappings[i]
		h.logger.Debugw("Checking join mapping for group names",
			"mapping_schema", m.Schema,
			"mapping_table", m.Table,
			"mapping_column", m.Column,
			"looking_for_schema", schema,
			"looking_for_table", table,
			"looking_for_column", groupBy,
			"match", m.Schema == schema && m.Table == table && m.Column == groupBy,
		)
		if m.Schema == schema && m.Table == table && m.Column == groupBy {
			mapping = m
			break
		}
	}

	if mapping == nil {
		h.logger.Warnw("No join mapping found for group column",
			"schema", schema,
			"table", table,
			"column", groupBy,
			"available_mappings", len(h.config.JoinMappings),
		)
		return names
	}

	h.logger.Infow("Found join mapping for group column",
		"mapping", fmt.Sprintf("%s.%s.%s -> %s.%s.%s",
			mapping.Schema, mapping.Table, mapping.Column,
			mapping.ForeignSchema, mapping.ForeignTable, mapping.DisplayColumn),
	)

	var fkValues []any
	for key := range groups {
		if key != "" && key != "unknown" && key != "<nil>" {
			fkValues = append(fkValues, key)
		}
	}

	if len(fkValues) == 0 {
		h.logger.Warnw("No valid FK values to lookup for group names")
		return names
	}

	h.logger.Infow("Looking up FK display names for sheets",
		"foreign_schema", mapping.ForeignSchema,
		"foreign_table", mapping.ForeignTable,
		"foreign_key", mapping.ForeignKey,
		"display_column", mapping.DisplayColumn,
		"fk_count", len(fkValues),
		"fk_values", fkValues,
	)

	fkColumn := mapping.ForeignKey
	if fkColumn == "" {
		fkColumn = "id"
	}

	selectStr := fmt.Sprintf("%s,%s", fkColumn, mapping.DisplayColumn)

	query := h.supabaseClient.From(mapping.ForeignTable).
		WithContext(ctx).
		Select(selectStr).
		In(fkColumn, fkValues)

	if mapping.ForeignSchema != "" && mapping.ForeignSchema != "public" {
		query = query.Schema(mapping.ForeignSchema)
	}

	h.logger.Debugw("Executing FK lookup query",
		"table", mapping.ForeignTable,
		"schema", mapping.ForeignSchema,
		"select", selectStr,
		"in_column", fkColumn,
		"in_values", fkValues,
	)

	results, err := query.Execute()
	if err != nil {
		h.logger.Errorw("Failed to resolve FK names for sheets",
			"error", err,
			"foreign_table", mapping.ForeignSchema+"."+mapping.ForeignTable,
		)
		return names
	}

	h.logger.Infow("FK lookup results for sheets",
		"results_count", len(results),
		"results", results,
	)

	for _, row := range results {
		if fkVal, ok := row[fkColumn]; ok && fkVal != nil {
			key := fmt.Sprintf("%v", fkVal)
			if displayVal, ok := row[mapping.DisplayColumn]; ok && displayVal != nil {
				names[key] = fmt.Sprintf("%v", displayVal)
				h.logger.Infow("Resolved FK name for sheet",
					"key", key,
					"name", names[key],
				)
			}
		}
	}

	return names
}

func (h *ExportHandler) getUniqueSheetName(name string, used map[string]int) string {
	name = strings.Map(func(r rune) rune {
		if r == ':' || r == '\\' || r == '/' || r == '?' || r == '*' || r == '[' || r == ']' {
			return '_'
		}
		return r
	}, name)

	// Excel caps sheet names at 31 characters; 28 leaves room for "_N".
	// Cut by rune, not byte, so Japanese names aren't split mid-character.
	if r := []rune(name); len(r) > 28 {
		name = string(r[:28])
	}

	if name == "" {
		name = "Sheet"
	}

	baseName := name
	count := used[baseName]
	if count > 0 {
		name = fmt.Sprintf("%s_%d", baseName, count)
	}
	used[baseName] = count + 1

	return name
}

func (h *ExportHandler) sortByCreatedAt(data []map[string]any) {
	sort.SliceStable(data, func(i, j int) bool {
		aVal, aOk := data[i]["created_at"]
		bVal, bOk := data[j]["created_at"]
		if !aOk || !bOk {
			return false
		}
		return h.parseTime(aVal).Before(h.parseTime(bVal))
	})
}

// parseTime parses time value and keeps original timezone
func (h *ExportHandler) parseTime(val any) time.Time {
	switch v := val.(type) {
	case string:
		// Try RFC3339 (with timezone info)
		if t, err := time.Parse(time.RFC3339, v); err == nil {
			return t
		}
		// Try RFC3339Nano
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			return t
		}
		// Try with microseconds and timezone
		if t, err := time.Parse("2006-01-02T15:04:05.999999-07:00", v); err == nil {
			return t
		}
		if t, err := time.Parse("2006-01-02T15:04:05.999999Z07:00", v); err == nil {
			return t
		}
		// Try without timezone (assume UTC)
		if t, err := time.Parse("2006-01-02T15:04:05.999999", v); err == nil {
			return t
		}
		if t, err := time.Parse("2006-01-02T15:04:05", v); err == nil {
			return t
		}
		if t, err := time.Parse("2006-01-02", v); err == nil {
			return t
		}
	case time.Time:
		return v
	}
	return time.Time{}
}

func (h *ExportHandler) getColumnOrder(data []map[string]any, exclude string) []string {
	seen := make(map[string]struct{})
	for _, row := range data {
		for k := range row {
			if k == exclude {
				continue
			}
			seen[k] = struct{}{}
		}
	}
	return sortColumns(seen)
}

func sortColumns(seen map[string]struct{}) []string {
	columns := make([]string, 0, len(seen))
	for k := range seen {
		columns = append(columns, k)
	}

	priority := map[string]int{"id": 0, "uuid": 1, "created_at": 2, "updated_at": 3}

	sort.SliceStable(columns, func(i, j int) bool {
		pi, oki := priority[columns[i]]
		pj, okj := priority[columns[j]]
		if oki && okj {
			return pi < pj
		}
		if oki {
			return true
		}
		if okj {
			return false
		}
		return columns[i] < columns[j]
	})

	return columns
}

// cellValue converts a value to what goes in the sheet: timestamps in the
// display timezone, numeric text as numbers.
func (h *ExportHandler) cellValue(value any) any {
	switch v := value.(type) {
	case string:
		if v == "" {
			return nil
		}
		if t := h.parseTimeForExcel(v); !t.IsZero() {
			return t.In(h.timezone)
		}
		if h.isNumericString(v) {
			if num, err := strconv.ParseFloat(v, 64); err == nil {
				return num
			}
		}
		return v
	case time.Time:
		return v.In(h.timezone)
	case nil, float64, float32, int, int64, int32, bool:
		return v
	default:
		return fmt.Sprintf("%v", v)
	}
}

// parseTimeForExcel parses time string and returns time.Time
// It handles various formats including Supabase timestamptz
func (h *ExportHandler) parseTimeForExcel(v string) time.Time {
	if len(v) < 10 || v[4] != '-' {
		return time.Time{} // every format starts with yyyy-
	}

	// Common formats from Supabase/PostgreSQL
	formats := []string{
		time.RFC3339,
		time.RFC3339Nano,
		"2006-01-02T15:04:05.999999-07:00",
		"2006-01-02T15:04:05.999999Z",
		"2006-01-02T15:04:05.999999",
		"2006-01-02T15:04:05-07:00",
		"2006-01-02T15:04:05Z",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05.999999-07:00",
		"2006-01-02 15:04:05.999999+07:00",
		"2006-01-02 15:04:05.999999",
		"2006-01-02 15:04:05",
		"2006-01-02",
	}

	for _, format := range formats {
		if t, err := time.Parse(format, v); err == nil {
			return t
		}
	}

	return time.Time{}
}

func (h *ExportHandler) isNumericString(s string) bool {
	if s == "" {
		return false
	}

	if strings.Contains(s, "-") && len(s) > 10 {
		return false // Likely UUID
	}

	if len(s) > 15 {
		return false
	}

	hasDecimal := false
	hasDigit := false
	for i, r := range s {
		if r == '-' || r == '+' {
			if i != 0 {
				return false
			}
			continue
		}
		if r == '.' {
			if hasDecimal {
				return false
			}
			hasDecimal = true
			continue
		}
		if r >= '0' && r <= '9' {
			hasDigit = true
			continue
		}
		return false
	}

	return hasDigit
}

func (h *ExportHandler) calculateColumnWidth(colName string, data []map[string]any) float64 {
	maxLen := len(colName)
	sampleSize := widthSampleRows
	if len(data) < sampleSize {
		sampleSize = len(data)
	}

	for i := 0; i < sampleSize; i++ {
		if val, ok := data[i][colName]; ok && val != nil {
			if strLen := len(fmt.Sprintf("%v", val)); strLen > maxLen {
				maxLen = strLen
			}
		}
	}

	width := float64(maxLen) + 2
	if width < 8 {
		width = 8
	}
	if width > 50 {
		width = 50
	}
	return width
}

func (h *ExportHandler) generateFileName(tables []TableConfig) string {
	timestamp := time.Now().Format("20060102_150405")
	if len(tables) == 1 {
		name := tables[0].Table
		if tables[0].Schema != "" && tables[0].Schema != "public" {
			name = tables[0].Schema + "_" + name
		}
		return fmt.Sprintf("%s_%s.xlsx", name, timestamp)
	}
	return fmt.Sprintf("export_%d_tables_%s.xlsx", len(tables), timestamp)
}

func parseFloat(s string) (float64, error) {
	return strconv.ParseFloat(s, 64)
}

// ----------------------------------------------------------------------
// Sheet layout: tables name their own sheet (sheet_name), tables sharing
// a name stack onto one sheet, inline rows are allowed.
// ----------------------------------------------------------------------

func usesSheetLayout(tables []TableConfig) bool {
	for _, t := range tables {
		if t.SheetName != "" || len(t.Rows) > 0 {
			return true
		}
	}
	return false
}

type layoutSheet struct {
	name    string
	rows    []map[string]any
	columns []string
	hidden  map[string]bool
	inline  bool // keep caller's row order instead of sorting by created_at
}

// convertToExcelBySheet writes each table to the sheet it names, in request
// order. ProcessDownloadRaw keeps results at the same index as the request,
// so cfgs[i] describes tables[i].
func (h *ExportHandler) convertToExcelBySheet(
	ctx context.Context,
	cfgs []TableConfig,
	tables []TableData,
	cols columnMaps,
	isFiveMin bool,
) ([]byte, error) {
	var order []*layoutSheet
	byName := make(map[string]*layoutSheet)

	for i, table := range tables {
		if i >= len(cfgs) || len(table.Data) == 0 {
			continue
		}
		cfg := cfgs[i]

		schema := table.Schema
		if schema == "" {
			schema = "public"
		}

		name := cfg.SheetName
		if name == "" {
			name = table.Table
			if table.Schema != "" && table.Schema != "public" {
				name = table.Schema + "_" + table.Table
			}
		}

		data, err := h.downloadHandler.transformer.TransformTableData(ctx, schema, table.Table, table.Data)
		if err != nil {
			h.logger.Warnw("Failed to transform data, using raw data", "table", table.Table, "error", err)
			data = table.Data
		}

		inline := len(cfg.Rows) > 0
		if isFiveMin && !inline {
			before := len(data)
			data = groupByFiveMinutes(data, FiveMinLast)
			h.logger.Infow("Applied 5-min aggregation",
				"sheet", name,
				"table", table.Table,
				"rows_before", before,
				"rows_after", len(data),
			)
		}

		if len(data) == 0 {
			continue
		}

		s := byName[name]
		if s == nil {
			s = &layoutSheet{name: name, hidden: make(map[string]bool), inline: inline}
			byName[name] = s
			order = append(order, s)
		}
		s.rows = append(s.rows, data...)
		for _, c := range cfg.Columns {
			if !containsString(s.columns, c) {
				s.columns = append(s.columns, c)
			}
		}
		for _, c := range cfg.HideColumns {
			s.hidden[c] = true
		}
	}

	f := excelize.NewFile()
	defer f.Close()
	w, err := newSheetWriter(h, f, cols)
	if err != nil {
		return nil, err
	}

	for _, s := range order {
		if !s.inline {
			h.sortByCreatedAt(s.rows)
		}
		if err := w.writeRows(s.name, s.rows, h.orderedColumns(s.rows, s.columns, s.hidden)); err != nil {
			return nil, err
		}
	}
	return w.finish()
}

// orderedColumns: preferred columns first (in their order, if present),
// then everything else in the usual order, minus hidden ones.
func (h *ExportHandler) orderedColumns(data []map[string]any, preferred []string, hidden map[string]bool) []string {
	rest := h.getColumnOrder(data, "")
	present := make(map[string]bool, len(rest))
	for _, c := range rest {
		present[c] = true
	}

	out := make([]string, 0, len(rest))
	taken := make(map[string]bool, len(rest))
	for _, c := range preferred {
		if present[c] && !hidden[c] && !taken[c] {
			out = append(out, c)
			taken[c] = true
		}
	}
	for _, c := range rest {
		if !hidden[c] && !taken[c] {
			out = append(out, c)
			taken[c] = true
		}
	}
	return out
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// shiftDecimals divides a numeric cell value by 10^d (PLC decimal places).
// Non-numeric values, and d <= 0, pass through unchanged. The result is
// trimmed to 15 significant digits so float tails (386.00000000001) don't
// reach the sheet.
func shiftDecimals(v any, d int) any {
	if d <= 0 || v == nil {
		return v
	}
	if d > 10 {
		d = 10
	}
	var n float64
	switch x := v.(type) {
	case float64:
		n = x
	case float32:
		n = float64(x)
	case int:
		n = float64(x)
	case int64:
		n = float64(x)
	case int32:
		n = float64(x)
	case json.Number:
		f, err := x.Float64()
		if err != nil {
			return v
		}
		n = f
	case string:
		s := strings.TrimSpace(x)
		if s == "" {
			return v
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return v
		}
		n = f
	default:
		return v
	}
	if math.IsNaN(n) || math.IsInf(n, 0) {
		return v
	}
	r, err := strconv.ParseFloat(strconv.FormatFloat(n/math.Pow10(d), 'g', 15, 64), 64)
	if err != nil {
		return v
	}
	return r
}
