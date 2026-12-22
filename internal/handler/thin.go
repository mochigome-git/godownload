package handler

import (
	"sort"
	"time"
)

// ThinConfig leaves out rows logged inside the given time ranges (the
// dashboard sends the machine's idle time).
type ThinConfig struct {
	Ranges []ThinRange `json:"ranges"`
	// Keep one row per this many seconds inside a range. 0 keeps none.
	EverySeconds int `json:"every_seconds"`
}

type ThinRange struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"` // exclusive
}

// thinner decides row by row. Use one per table: the kept row of each slot
// is the first one seen.
type thinner struct {
	ranges []ThinRange
	every  time.Duration
	seen   map[int64]bool
}

func newThinner(cfg *ThinConfig) *thinner {
	if cfg == nil || len(cfg.Ranges) == 0 {
		return nil
	}
	ranges := append([]ThinRange(nil), cfg.Ranges...)
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].From.Before(ranges[j].From) })

	// Merge overlaps so one binary search finds the range
	merged := ranges[:0]
	for _, r := range ranges {
		if !r.To.After(r.From) {
			continue
		}
		if n := len(merged); n > 0 && !r.From.After(merged[n-1].To) {
			if r.To.After(merged[n-1].To) {
				merged[n-1].To = r.To
			}
			continue
		}
		merged = append(merged, r)
	}
	return &thinner{
		ranges: merged,
		every:  time.Duration(cfg.EverySeconds) * time.Second,
		seen:   make(map[int64]bool),
	}
}

// keep reports whether the row stays in the file. Rows without a readable
// created_at always stay.
func (t *thinner) keep(row map[string]any) bool {
	if t == nil {
		return true
	}
	ts, ok := parseAnyTime(row["created_at"])
	if !ok {
		return true
	}
	i := sort.Search(len(t.ranges), func(i int) bool { return t.ranges[i].To.After(ts) })
	if i == len(t.ranges) || ts.Before(t.ranges[i].From) {
		return true
	}
	if t.every <= 0 {
		return false
	}
	slot := ts.UnixNano() / int64(t.every)
	if t.seen[slot] {
		return false
	}
	t.seen[slot] = true
	return true
}
