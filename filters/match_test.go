package filters

import (
	"encoding/json"
	"sync"
	"testing"
)

func Test_Match(t *testing.T) {
	type testcase struct {
		name            string
		relationshipKey string
		relationshipID  string
	}

	var tests = []testcase{
		{
			name:            "non-empty key and id",
			relationshipKey: "users",
			relationshipID:  "user-1",
		},
		{
			name:            "empty key",
			relationshipKey: "",
			relationshipID:  "entry-1",
		},
		{
			name:            "empty id",
			relationshipKey: "users",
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
			f := Match(tt.relationshipKey, tt.relationshipID)
			if f == nil {
				t.Fatal("Match returned nil")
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

func Test_MatchFilter_JSON(t *testing.T) {
	type testcase struct {
		name     string
		filter   *MatchFilter
		wantJSON string
	}

	var tests = []testcase{
		{
			name:     "non-empty fields",
			filter:   Match("users", "user-1"),
			wantJSON: `{"relationshipKey":"users","relationshipID":"user-1"}`,
		},
		{
			name:     "empty fields",
			filter:   Match("", ""),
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

			var decoded MatchFilter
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

func Test_Match_Concurrent(t *testing.T) {
	const (
		goroutines = 16
		iterations = 100
	)

	var (
		f  = Match("users", "user-1")
		wg sync.WaitGroup
	)

	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()

			for i := 0; i < iterations; i++ {
				if f.RelationshipKey != "users" {
					t.Errorf("RelationshipKey = %q, want %q", f.RelationshipKey, "users")
				}

				if f.RelationshipID != "user-1" {
					t.Errorf("RelationshipID = %q, want %q", f.RelationshipID, "user-1")
				}
			}
		}()
	}

	wg.Wait()
}
