package handler

import (
	"fmt"
	"strings"
	"time"

	"github.com/xuri/excelize/v2"
)

// The column width comes from the header and this many rows.
const widthSampleRows = 100

// sheetWriter writes sheets one after another, row by row. excelize spills
// large sheets to a temp file, so the workbook is not held in memory.
type sheetWriter struct {
	h    *ExportHandler
	f    *excelize.File
	cols columnMaps

	used    map[string]int
	created bool

	headerStyle   int
	dateStyle     int
	decimalStyles map[int]int

	sw      *excelize.StreamWriter
	sheet   string
	columns []string
	line    int
	values  []any
}

func newSheetWriter(h *ExportHandler, f *excelize.File, cols columnMaps) (*sheetWriter, error) {
	w := &sheetWriter{h: h, f: f, cols: cols, used: make(map[string]int), decimalStyles: make(map[int]int)}

	var err error
	if w.headerStyle, err = f.NewStyle(&excelize.Style{
		Font:      &excelize.Font{Bold: true},
		Fill:      excelize.Fill{Type: "pattern", Color: []string{"#E0E0E0"}, Pattern: 1},
		Alignment: &excelize.Alignment{Horizontal: "center"},
	}); err != nil {
		return nil, err
	}
	if w.dateStyle, err = f.NewStyle(&excelize.Style{
		NumFmt:    22, // date and time
		Alignment: &excelize.Alignment{Horizontal: "center"},
	}); err != nil {
		return nil, err
	}
	if cols.showDecimals {
		for _, d := range cols.decimals {
			d = clampDecimals(d)
			if _, ok := w.decimalStyles[d]; ok || d == 0 {
				continue
			}
			format := "0." + strings.Repeat("0", d)
			if w.decimalStyles[d], err = f.NewStyle(&excelize.Style{CustomNumFmt: &format}); err != nil {
				return nil, err
			}
		}
	}
	return w, nil
}

func clampDecimals(d int) int {
	return max(0, min(d, 10))
}

// begin starts a sheet: header row and column widths.
func (w *sheetWriter) begin(name string, columns []string, sample []map[string]any) error {
	w.sheet = w.h.getUniqueSheetName(name, w.used)
	if !w.created {
		if err := w.f.SetSheetName(w.f.GetSheetName(0), w.sheet); err != nil {
			return fmt.Errorf("sheet %q: %w", w.sheet, err)
		}
		w.created = true
	} else if _, err := w.f.NewSheet(w.sheet); err != nil {
		return fmt.Errorf("sheet %q: %w", w.sheet, err)
	}

	var err error
	if w.sw, err = w.f.NewStreamWriter(w.sheet); err != nil {
		return fmt.Errorf("sheet %q: %w", w.sheet, err)
	}
	w.columns = columns
	w.values = make([]any, len(columns))
	w.line = 0

	for i, col := range columns {
		if err := w.sw.SetColWidth(i+1, i+1, w.h.calculateColumnWidth(col, sample)); err != nil {
			return fmt.Errorf("sheet %q: %w", w.sheet, err)
		}
	}
	for i, col := range columns {
		header := col
		if mapped, ok := w.cols.headers[col]; ok {
			header = mapped
		}
		w.values[i] = excelize.Cell{StyleID: w.headerStyle, Value: header}
	}
	return w.flushRow()
}

func (w *sheetWriter) row(row map[string]any) error {
	for i, col := range w.columns {
		raw := row[col]
		d := clampDecimals(w.cols.decimals[col])
		v := w.h.cellValue(shiftDecimals(raw, d))
		switch v.(type) {
		case time.Time:
			w.values[i] = excelize.Cell{StyleID: w.dateStyle, Value: v}
		case float64:
			if style := w.decimalStyles[d]; style != 0 {
				w.values[i] = excelize.Cell{StyleID: style, Value: v}
			} else {
				w.values[i] = v
			}
		default:
			w.values[i] = v
		}
	}
	return w.flushRow()
}

func (w *sheetWriter) flushRow() error {
	w.line++
	if w.line > excelize.TotalRows {
		return fmt.Errorf("sheet %q has more rows than Excel allows (%d); choose a shorter period", w.sheet, excelize.TotalRows)
	}
	cell, err := excelize.CoordinatesToCellName(1, w.line)
	if err != nil {
		return err
	}
	return w.sw.SetRow(cell, w.values)
}

func (w *sheetWriter) end() error {
	return w.sw.Flush()
}

// writeRows writes a whole sheet from rows in memory. No rows, no sheet.
func (w *sheetWriter) writeRows(name string, rows []map[string]any, columns []string) error {
	if len(rows) == 0 {
		return nil
	}
	if err := w.begin(name, columns, rows); err != nil {
		return err
	}
	for _, row := range rows {
		if err := w.row(row); err != nil {
			return err
		}
	}
	return w.end()
}

func (w *sheetWriter) finish() ([]byte, error) {
	if !w.created {
		_ = w.f.SetCellValue(w.f.GetSheetName(0), "A1", "No data")
	}
	buf, err := w.f.WriteToBuffer()
	if err != nil {
		return nil, fmt.Errorf("failed to write Excel buffer: %w", err)
	}
	return buf.Bytes(), nil
}
