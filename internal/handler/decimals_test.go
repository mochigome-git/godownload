package handler

import (
	"encoding/json"
	"testing"
)

func TestShiftDecimals(t *testing.T) {
	cases := []struct {
		in   any
		d    int
		want any
	}{
		{float64(38600), 2, 386.0},
		{float64(803), 1, 80.3},
		{int64(7), 3, 0.007},
		{"12345", 2, 123.45},
		{json.Number("-15"), 1, -1.5},
		{float64(38600), 0, float64(38600)},
		{"PASS", 2, "PASS"},
		{"", 2, ""},
		{nil, 2, nil},
		{true, 2, true},
	}
	for _, c := range cases {
		if got := shiftDecimals(c.in, c.d); got != c.want {
			t.Errorf("shiftDecimals(%#v, %d) = %#v, want %#v", c.in, c.d, got, c.want)
		}
	}
}
