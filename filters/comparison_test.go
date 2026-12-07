package filters

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
)

func Test_Comparison(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		fn              ComparisonFn
		input           string
		wantOK          bool
		wantErr         error
	}

	var (
		errBoom = errors.New("boom")
		matchFn = func(relationshipID string) (ok bool, err error) {
			return relationshipID == "match", nil
		}
		errFn = func(relationshipID string) (ok bool, err error) {
			return false, errBoom
		}
	)

	var tests = []testcase{
		{
			name:            "non-nil callback match",
			relationshipKey: "users",
			fn:              matchFn,
			input:           "match",
			wantOK:          true,
		},
		{
			name:            "non-nil callback mismatch",
			relationshipKey: "users",
			fn:              matchFn,
			input:           "other",
			wantOK:          false,
		},
		{
			name:            "empty relationshipKey for entry IDs",
			relationshipKey: "",
			fn:              matchFn,
			input:           "match",
			wantOK:          true,
		},
		{
			name:            "callback error propagation",
			relationshipKey: "users",
			fn:              errFn,
			input:           "anything",
			wantOK:          false,
			wantErr:         errBoom,
		},
		{
			name:            "nil callback defaults to nopComparisonFn",
			relationshipKey: "users",
			fn:              nil,
			input:           "anything",
			wantOK:          true,
		},
		{
			name:            "nil callback with empty input",
			relationshipKey: "",
			fn:              nil,
			input:           "",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := Comparison(tt.relationshipKey, tt.fn)
			if f == nil {
				t.Fatal("Comparison returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != "" {
				t.Errorf("RangeStart = %q, want empty", f.RangeStart)
			}

			if f.RangeEnd != "" {
				t.Errorf("RangeEnd = %q, want empty", f.RangeEnd)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Comparison(%q) err = %v, want %v", tt.input, err, tt.wantErr)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_ComparisonWithRange(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		rangeStart      string
		rangeEnd        string
		fn              ComparisonFn
		input           string
		wantOK          bool
		wantErr         error
	}

	var (
		errBoom = errors.New("boom")
		prefixA = func(relationshipID string) (ok bool, err error) {
			return len(relationshipID) > 0 && relationshipID[0] == 'a', nil
		}
		errFn = func(relationshipID string) (ok bool, err error) {
			return false, errBoom
		}
	)

	var tests = []testcase{
		{
			name:            "bounded with non-nil callback true",
			relationshipKey: "tags",
			rangeStart:      "a",
			rangeEnd:        "m",
			fn:              prefixA,
			input:           "alpha",
			wantOK:          true,
		},
		{
			name:            "bounded with non-nil callback false",
			relationshipKey: "tags",
			rangeStart:      "a",
			rangeEnd:        "m",
			fn:              prefixA,
			input:           "beta",
			wantOK:          false,
		},
		{
			name:            "empty start bound",
			relationshipKey: "tags",
			rangeStart:      "",
			rangeEnd:        "m",
			fn:              prefixA,
			input:           "apple",
			wantOK:          true,
		},
		{
			name:            "empty end bound",
			relationshipKey: "",
			rangeStart:      "a",
			rangeEnd:        "",
			fn:              errFn,
			input:           "apple",
			wantOK:          false,
			wantErr:         errBoom,
		},
		{
			name:            "nil callback defaults to nopComparisonFn",
			relationshipKey: "tags",
			rangeStart:      "a",
			rangeEnd:        "z",
			fn:              nil,
			input:           "m",
			wantOK:          true,
		},
		{
			name:            "nil callback with empty bounds and empty input",
			relationshipKey: "",
			rangeStart:      "",
			rangeEnd:        "",
			fn:              nil,
			input:           "",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := ComparisonWithRange(tt.relationshipKey, tt.rangeStart, tt.rangeEnd, tt.fn)
			if f == nil {
				t.Fatal("ComparisonWithRange returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != tt.rangeStart {
				t.Errorf("RangeStart = %q, want %q", f.RangeStart, tt.rangeStart)
			}

			if f.RangeEnd != tt.rangeEnd {
				t.Errorf("RangeEnd = %q, want %q", f.RangeEnd, tt.rangeEnd)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if !errors.Is(err, tt.wantErr) {
				t.Errorf("Comparison(%q) err = %v, want %v", tt.input, err, tt.wantErr)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_LessThan(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		bound           string
		input           string
		wantOK          bool
	}

	var tests = []testcase{
		{
			name:            "less than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "a",
			wantOK:          true,
		},
		{
			name:            "equal to bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "m",
			wantOK:          false,
		},
		{
			name:            "greater than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "z",
			wantOK:          false,
		},
		{
			name:            "empty input less than non-empty bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "",
			wantOK:          true,
		},
		{
			name:            "empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "",
			wantOK:          false,
		},
		{
			name:            "non-empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "a",
			wantOK:          false,
		},
		{
			name:            "lexical ordering 10 less than 2",
			relationshipKey: "scores",
			bound:           "2",
			input:           "10",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := LessThan(tt.relationshipKey, tt.bound)
			if f == nil {
				t.Fatal("LessThan returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != "" {
				t.Errorf("RangeStart = %q, want empty", f.RangeStart)
			}

			if f.RangeEnd != tt.bound {
				t.Errorf("RangeEnd = %q, want %q", f.RangeEnd, tt.bound)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if err != nil {
				t.Errorf("Comparison(%q) err = %v, want nil", tt.input, err)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_LessThanOrEqualTo(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		bound           string
		input           string
		wantOK          bool
	}

	var tests = []testcase{
		{
			name:            "less than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "a",
			wantOK:          true,
		},
		{
			name:            "equal to bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "m",
			wantOK:          true,
		},
		{
			name:            "greater than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "z",
			wantOK:          false,
		},
		{
			name:            "empty input less than non-empty bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "",
			wantOK:          true,
		},
		{
			name:            "empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "",
			wantOK:          true,
		},
		{
			name:            "non-empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "a",
			wantOK:          false,
		},
		{
			name:            "lexical ordering 10 less than or equal to 2",
			relationshipKey: "scores",
			bound:           "2",
			input:           "10",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := LessThanOrEqualTo(tt.relationshipKey, tt.bound)
			if f == nil {
				t.Fatal("LessThanOrEqualTo returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != "" {
				t.Errorf("RangeStart = %q, want empty", f.RangeStart)
			}

			if f.RangeEnd != tt.bound {
				t.Errorf("RangeEnd = %q, want %q", f.RangeEnd, tt.bound)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if err != nil {
				t.Errorf("Comparison(%q) err = %v, want nil", tt.input, err)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_GreaterThan(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		bound           string
		input           string
		wantOK          bool
	}

	var tests = []testcase{
		{
			name:            "less than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "a",
			wantOK:          false,
		},
		{
			name:            "equal to bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "m",
			wantOK:          false,
		},
		{
			name:            "greater than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "z",
			wantOK:          true,
		},
		{
			name:            "empty input with non-empty bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "",
			wantOK:          false,
		},
		{
			name:            "empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "",
			wantOK:          false,
		},
		{
			name:            "non-empty input greater than empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "a",
			wantOK:          true,
		},
		{
			name:            "lexical ordering 2 greater than 10",
			relationshipKey: "scores",
			bound:           "10",
			input:           "2",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := GreaterThan(tt.relationshipKey, tt.bound)
			if f == nil {
				t.Fatal("GreaterThan returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != tt.bound {
				t.Errorf("RangeStart = %q, want %q", f.RangeStart, tt.bound)
			}

			if f.RangeEnd != "" {
				t.Errorf("RangeEnd = %q, want empty", f.RangeEnd)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if err != nil {
				t.Errorf("Comparison(%q) err = %v, want nil", tt.input, err)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_GreaterThanOrEqualTo(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		bound           string
		input           string
		wantOK          bool
	}

	var tests = []testcase{
		{
			name:            "less than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "a",
			wantOK:          false,
		},
		{
			name:            "equal to bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "m",
			wantOK:          true,
		},
		{
			name:            "greater than bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "z",
			wantOK:          true,
		},
		{
			name:            "empty input with non-empty bound",
			relationshipKey: "scores",
			bound:           "m",
			input:           "",
			wantOK:          false,
		},
		{
			name:            "empty input with empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "",
			wantOK:          true,
		},
		{
			name:            "non-empty input greater than empty bound",
			relationshipKey: "",
			bound:           "",
			input:           "a",
			wantOK:          true,
		},
		{
			name:            "lexical ordering 2 greater than or equal to 10",
			relationshipKey: "scores",
			bound:           "10",
			input:           "2",
			wantOK:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := GreaterThanOrEqualTo(tt.relationshipKey, tt.bound)
			if f == nil {
				t.Fatal("GreaterThanOrEqualTo returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != tt.bound {
				t.Errorf("RangeStart = %q, want %q", f.RangeStart, tt.bound)
			}

			if f.RangeEnd != "" {
				t.Errorf("RangeEnd = %q, want empty", f.RangeEnd)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			ok, err := f.Comparison(tt.input)
			if err != nil {
				t.Errorf("Comparison(%q) err = %v, want nil", tt.input, err)
			}

			if ok != tt.wantOK {
				t.Errorf("Comparison(%q) ok = %v, want %v", tt.input, ok, tt.wantOK)
			}
		})
	}
}

func Test_Range(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		rangeStart      string
		rangeEnd        string
		inputs          []string
	}

	var tests = []testcase{
		{
			name:            "bounded range",
			relationshipKey: "dates",
			rangeStart:      "2024-01-01",
			rangeEnd:        "2024-12-31",
			inputs:          []string{"", "2023-12-31", "2024-01-01", "2024-06-15", "2024-12-31", "2025-01-01"},
		},
		{
			name:            "open start bound",
			relationshipKey: "dates",
			rangeStart:      "",
			rangeEnd:        "m",
			inputs:          []string{"", "a", "m", "z"},
		},
		{
			name:            "open end bound",
			relationshipKey: "",
			rangeStart:      "m",
			rangeEnd:        "",
			inputs:          []string{"", "a", "m", "z"},
		},
		{
			name:            "both bounds empty",
			relationshipKey: "",
			rangeStart:      "",
			rangeEnd:        "",
			inputs:          []string{"", "a", "z"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := Range(tt.relationshipKey, tt.rangeStart, tt.rangeEnd)
			if f == nil {
				t.Fatal("Range returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RangeStart != tt.rangeStart {
				t.Errorf("RangeStart = %q, want %q", f.RangeStart, tt.rangeStart)
			}

			if f.RangeEnd != tt.rangeEnd {
				t.Errorf("RangeEnd = %q, want %q", f.RangeEnd, tt.rangeEnd)
			}

			if f.Comparison == nil {
				t.Fatal("Comparison callback is nil")
			}

			for _, in := range tt.inputs {
				ok, err := f.Comparison(in)
				if err != nil {
					t.Errorf("Comparison(%q) err = %v, want nil", in, err)
				}

				if !ok {
					t.Errorf("Comparison(%q) ok = false, want true", in)
				}
			}
		})
	}
}

func Test_ComparisonFilter_JSON(t *testing.T) {
	type testcase struct {
		name     string
		filter   *ComparisonFilter
		wantJSON string
	}

	var tests = []testcase{
		{
			name:     "bounded filter omits Comparison callback",
			filter:   ComparisonWithRange("users", "a", "z", func(id string) (ok bool, err error) { return id == "m", nil }),
			wantJSON: `{"relationshipKey":"users","rangeStart":"a","rangeEnd":"z"}`,
		},
		{
			name:     "empty fields preserved",
			filter:   Comparison("", nil),
			wantJSON: `{"relationshipKey":"","rangeStart":"","rangeEnd":""}`,
		},
		{
			name:     "range filter marshals bounds only",
			filter:   Range("dates", "2024-01", "2024-12"),
			wantJSON: `{"relationshipKey":"dates","rangeStart":"2024-01","rangeEnd":"2024-12"}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			raw, err := json.Marshal(tt.filter)
			if err != nil {
				t.Fatalf("json.Marshal err = %v", err)
			}

			if string(raw) != tt.wantJSON {
				t.Errorf("json.Marshal = %s, want %s", raw, tt.wantJSON)
			}

			var decoded ComparisonFilter
			if err = json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("json.Unmarshal err = %v", err)
			}

			if decoded.RelationshipKey != tt.filter.RelationshipKey {
				t.Errorf("decoded.RelationshipKey = %q, want %q", decoded.RelationshipKey, tt.filter.RelationshipKey)
			}

			if decoded.RangeStart != tt.filter.RangeStart {
				t.Errorf("decoded.RangeStart = %q, want %q", decoded.RangeStart, tt.filter.RangeStart)
			}

			if decoded.RangeEnd != tt.filter.RangeEnd {
				t.Errorf("decoded.RangeEnd = %q, want %q", decoded.RangeEnd, tt.filter.RangeEnd)
			}

			if decoded.Comparison != nil {
				t.Error("decoded.Comparison != nil, want nil due to json:\"-\"")
			}
		})
	}

	t.Run("unmarshal ignores Comparison field in JSON payload", func(t *testing.T) {
		var (
			payload = []byte(`{"relationshipKey":"users","Comparison":"ignored","rangeStart":"a","rangeEnd":"z"}`)
			decoded ComparisonFilter
		)

		if err := json.Unmarshal(payload, &decoded); err != nil {
			t.Fatalf("json.Unmarshal err = %v", err)
		}

		if decoded.RelationshipKey != "users" || decoded.RangeStart != "a" || decoded.RangeEnd != "z" {
			t.Errorf("unexpected decoded fields: %+v", decoded)
		}

		if decoded.Comparison != nil {
			t.Error("decoded.Comparison != nil, want nil")
		}
	})
}

func Test_Comparison_Concurrent(t *testing.T) {
	type check struct {
		filter  *ComparisonFilter
		wantKey string
		input   string
		wantOK  bool
	}

	var checks = []check{
		{
			filter:  Comparison("k1", func(id string) (ok bool, err error) { return id == "target", nil }),
			wantKey: "k1",
			input:   "target",
			wantOK:  true,
		},
		{
			filter:  ComparisonWithRange("k2", "a", "z", nil),
			wantKey: "k2",
			input:   "anything",
			wantOK:  true,
		},
		{
			filter:  LessThan("k3", "m"),
			wantKey: "k3",
			input:   "a",
			wantOK:  true,
		},
		{
			filter:  LessThanOrEqualTo("k4", "m"),
			wantKey: "k4",
			input:   "m",
			wantOK:  true,
		},
		{
			filter:  GreaterThan("k5", "m"),
			wantKey: "k5",
			input:   "a",
			wantOK:  false,
		},
		{
			filter:  GreaterThanOrEqualTo("k6", "m"),
			wantKey: "k6",
			input:   "m",
			wantOK:  true,
		},
		{
			filter:  Range("k7", "a", "z"),
			wantKey: "k7",
			input:   "b",
			wantOK:  true,
		},
	}

	const (
		goroutines = 16
		iterations = 100
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()

			for i := 0; i < iterations; i++ {
				for _, c := range checks {
					if c.filter.RelationshipKey != c.wantKey {
						t.Errorf("RelationshipKey = %q, want %q", c.filter.RelationshipKey, c.wantKey)
					}

					ok, err := c.filter.Comparison(c.input)
					if err != nil {
						t.Errorf("Comparison(%q) err = %v, want nil", c.input, err)
					}

					if ok != c.wantOK {
						t.Errorf("Comparison(%q) ok = %v, want %v", c.input, ok, c.wantOK)
					}
				}
			}
		}()
	}

	wg.Wait()
}
