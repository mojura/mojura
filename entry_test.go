package mojura

import "testing"

func Test_Entry_Accessors(t *testing.T) {
	type testcase struct {
		name      string
		id        string
		createdAt int64
		updatedAt int64
	}

	var tests = []testcase{
		{
			name:      "zero values",
			id:        "",
			createdAt: 0,
			updatedAt: 0,
		},
		{
			name:      "populated values",
			id:        "00000042",
			createdAt: 1700000000,
			updatedAt: 1700000100,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var e Entry
			e.SetID(tt.id)
			e.SetCreatedAt(tt.createdAt)
			e.SetUpdatedAt(tt.updatedAt)

			if got := e.GetID(); got != tt.id {
				t.Fatalf("GetID() = %q, want %q", got, tt.id)
			}

			if got := e.GetCreatedAt(); got != tt.createdAt {
				t.Fatalf("GetCreatedAt() = %d, want %d", got, tt.createdAt)
			}

			if got := e.GetUpdatedAt(); got != tt.updatedAt {
				t.Fatalf("GetUpdatedAt() = %d, want %d", got, tt.updatedAt)
			}

			if got := e.GetRelationshipIDs(); got != "" {
				t.Fatalf("GetRelationshipIDs() = %q, want empty", got)
			}

			if got := e.GetRelationships(); got != nil {
				t.Fatalf("GetRelationships() = %v, want nil", got)
			}
		})
	}
}
