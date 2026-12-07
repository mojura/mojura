package filters

import (
	"encoding/json"
	"sync"
	"testing"
)

func Test_InverseMatch(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		relationshipID  string
	}

	var tests = []testcase{
		{
			name:            "non-empty key and id",
			relationshipKey: "status",
			relationshipID:  "archived",
		},
		{
			name:            "empty key",
			relationshipKey: "",
			relationshipID:  "entry-1",
		},
		{
			name:            "empty id",
			relationshipKey: "status",
			relationshipID:  "",
		},
		{
			name:            "both empty",
			relationshipKey: "",
			relationshipID:  "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := InverseMatch(tt.relationshipKey, tt.relationshipID)
			if f == nil {
				t.Fatal("InverseMatch returned nil")
			}

			if f.RelationshipKey != tt.relationshipKey {
				t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, tt.relationshipKey)
			}

			if f.RelationshipID != tt.relationshipID {
				t.Errorf("RelationshipID = %q, want %q", f.RelationshipID, tt.relationshipID)
			}
		})
	}
}

func Test_InverseMatchFilter_JSON(t *testing.T) {
	type testcase struct {
		name     string
		filter   *InverseMatchFilter
		wantJSON string
	}

	var tests = []testcase{
		{
			name:     "non-empty fields",
			filter:   InverseMatch("status", "archived"),
			wantJSON: `{"relationshipKey":"status","relationshipID":"archived"}`,
		},
		{
			name:     "empty fields",
			filter:   InverseMatch("", ""),
			wantJSON: `{"relationshipKey":"","relationshipID":""}`,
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

			var decoded InverseMatchFilter
			if err = json.Unmarshal(raw, &decoded); err != nil {
				t.Fatalf("json.Unmarshal err = %v", err)
			}

			if decoded.RelationshipKey != tt.filter.RelationshipKey {
				t.Errorf("decoded.RelationshipKey = %q, want %q", decoded.RelationshipKey, tt.filter.RelationshipKey)
			}

			if decoded.RelationshipID != tt.filter.RelationshipID {
				t.Errorf("decoded.RelationshipID = %q, want %q", decoded.RelationshipID, tt.filter.RelationshipID)
			}
		})
	}
}

func Test_InverseMatch_Concurrent(t *testing.T) {
	const (
		goroutines = 16
		iterations = 100
	)

	var (
		f  = InverseMatch("status", "archived")
		wg sync.WaitGroup
	)

	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()

			for i := 0; i < iterations; i++ {
				if f.RelationshipKey != "status" {
					t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, "status")
				}

				if f.RelationshipID != "archived" {
					t.Errorf("RelationshipID = %q, want %q", f.RelationshipID, "archived")
				}
			}
		}()
	}

	wg.Wait()
}
