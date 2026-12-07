package mojura

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

func Test_Relationships_Append(t *testing.T) {
	type testcase struct {
		name  string
		slots [][]string
		want  Relationships
	}

	var tests = []testcase{
		{
			name:  "empty slot",
			slots: [][]string{{}},
			want:  Relationships{nil},
		},
		{
			name:  "single and multiple IDs",
			slots: [][]string{{"user_1"}, {"tag_a", "tag_b"}},
			want:  Relationships{Relationship{"user_1"}, Relationship{"tag_a", "tag_b"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var r Relationships
			for _, slot := range tt.slots {
				r.Append(slot...)
			}

			if len(r) != len(tt.want) {
				t.Fatalf("len(r) = %d, want %d", len(r), len(tt.want))
			}

			for i := range tt.want {
				if len(r[i]) != len(tt.want[i]) {
					t.Fatalf("len(r[%d]) = %d, want %d", i, len(r[i]), len(tt.want[i]))
				}

				for j := range tt.want[i] {
					if r[i][j] != tt.want[i][j] {
						t.Fatalf("r[%d][%d] = %q, want %q", i, j, r[i][j], tt.want[i][j])
					}
				}
			}
		})
	}
}

func Test_Relationships_Has(t *testing.T) {
	type testcase struct {
		name string
		rel  Relationship
		id   string
		want bool
	}

	var tests = []testcase{
		{
			name: "nil relationship",
			rel:  nil,
			id:   "a",
			want: false,
		},
		{
			name: "empty relationship",
			rel:  Relationship{},
			id:   "a",
			want: false,
		},
		{
			name: "present",
			rel:  Relationship{"a", "b", "c"},
			id:   "b",
			want: true,
		},
		{
			name: "absent",
			rel:  Relationship{"a", "b", "c"},
			id:   "z",
			want: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.rel.Has(tt.id); got != tt.want {
				t.Fatalf("Has(%q) = %v, want %v", tt.id, got, tt.want)
			}
		})
	}
}

func Test_Relationships_delta(t *testing.T) {
	addErr := errors.New("add failed")
	removeErr := errors.New("remove failed")

	type testcase struct {
		name        string
		newRel      Relationship
		oldRel      Relationship
		failAdd     bool
		failRemove  bool
		wantAdded   []string
		wantRemoved []string
		wantErr     error
		wantErrSub  string
	}

	var tests = []testcase{
		{
			name:   "both nil",
			newRel: nil,
			oldRel: nil,
		},
		{
			name:        "add from empty",
			newRel:      Relationship{"a", "b"},
			oldRel:      nil,
			wantAdded:   []string{"a", "b"},
			wantRemoved: nil,
		},
		{
			name:        "remove all",
			newRel:      nil,
			oldRel:      Relationship{"a", "b"},
			wantAdded:   nil,
			wantRemoved: []string{"a", "b"},
		},
		{
			name:        "overlap add and remove",
			newRel:      Relationship{"b", "c"},
			oldRel:      Relationship{"a", "b"},
			wantAdded:   []string{"c"},
			wantRemoved: []string{"a"},
		},
		{
			name:       "onAdd error",
			newRel:     Relationship{"b", "c"},
			oldRel:     Relationship{"a", "b"},
			failAdd:    true,
			wantAdded:  []string{"c"},
			wantErr:    addErr,
			wantErrSub: "error setting relationship <[b c]>",
		},
		{
			name:        "onRemove error",
			newRel:      Relationship{"b", "c"},
			oldRel:      Relationship{"a", "b"},
			failRemove:  true,
			wantAdded:   []string{"c"},
			wantRemoved: []string{"a"},
			wantErr:     removeErr,
			wantErrSub:  "error unsetting relationship <[a b]>",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				added   []string
				removed []string
			)

			onAdd := func(id []byte) error {
				added = append(added, string(id))
				if tt.failAdd {
					return addErr
				}

				return nil
			}

			onRemove := func(id []byte) error {
				removed = append(removed, string(id))
				if tt.failRemove {
					return removeErr
				}

				return nil
			}

			err := tt.newRel.delta(tt.oldRel, onAdd, onRemove)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("delta() error = %v, want %v", err, tt.wantErr)
			}

			if tt.wantErrSub != "" && !strings.Contains(err.Error(), tt.wantErrSub) {
				t.Fatalf("delta() error = %q, want substring %q", err.Error(), tt.wantErrSub)
			}

			if !reflect.DeepEqual(added, tt.wantAdded) {
				t.Fatalf("added = %v, want %v", added, tt.wantAdded)
			}

			if !reflect.DeepEqual(removed, tt.wantRemoved) {
				t.Fatalf("removed = %v, want %v", removed, tt.wantRemoved)
			}
		})
	}
}
