package mojura

import (
	"errors"
	"slices"
	"testing"
)

type (
	testUserID  string
	testTagList []string
)

type testNoTagEntry struct {
	Entry
	Name  string
	Count int
}

type testIgnoredFieldEntry struct {
	Entry
	Ignored int `mojura:"-"`
}

type testSupportedEntry struct {
	Entry
	UserID   string       `mojura:"rel:users"`
	OrgID    *string      `mojura:"rel:orgs"`
	Tags     []string     `mojura:"rel:tags"`
	CustomID testUserID   `mojura:"rel:customUsers"`
	CustomPt *testUserID  `mojura:"rel:customPtrUsers"`
	CustomSl []testUserID `mojura:"rel:customSliceUsers"`
	TagList  testTagList  `mojura:"rel:tagLists"`
	Ignored  int          `mojura:"-"`
}

type testMultiFieldSameBucketEntry struct {
	Entry
	OwnerID    string   `mojura:"rel:users"`
	Tags       []string `mojura:"rel:tags"`
	ReviewerID string   `mojura:"rel:users"`
	BackupID   *string  `mojura:"rel:users"`
}

// TestEmbeddedValueMeta provides tagged fields for value-embedded struct tests.
type TestEmbeddedValueMeta struct {
	TenantID string   `mojura:"rel:tenants"`
	Labels   []string `mojura:"rel:labels"`
}

// TestEmbeddedPtrMeta provides tagged fields for pointer-embedded struct tests.
type TestEmbeddedPtrMeta struct {
	ParentID string `mojura:"rel:parents"`
}

type testEmbeddedEntry struct {
	Entry
	TestEmbeddedValueMeta
	*TestEmbeddedPtrMeta
	OwnerID string `mojura:"rel:users"`
}

type testUnexportedTaggedEntry struct {
	userID string `mojura:"rel:users"`
}

type testUnexportedIgnoredEntry struct {
	secret string `mojura:"-"`
}

type testEmptyBucketEntry struct {
	UserID string `mojura:"rel:"`
}

type testWhitespaceBucketEntry struct {
	UserID string `mojura:"rel:   "`
}

type testUnknownDirectiveEntry struct {
	UserID string `mojura:"foo"`
}

type testExtraOptionEntry struct {
	UserID string `mojura:"rel:users,extra"`
}

type testEmptyTagEntry struct {
	UserID string `mojura:""`
}

type testUnsupportedIntEntry struct {
	Count int `mojura:"rel:counts"`
}

type testUnsupportedMapEntry struct {
	Meta map[string]string `mojura:"rel:meta"`
}

type testUnsupportedStructEntry struct {
	Meta struct{} `mojura:"rel:meta"`
}

type testUnsupportedIntPtrEntry struct {
	Count *int `mojura:"rel:counts"`
}

type testUnsupportedIntSliceEntry struct {
	Counts []int `mojura:"rel:counts"`
}

type testUnsupportedStringSlicePtrEntry struct {
	Tags *[]string `mojura:"rel:tags"`
}

type testUnsupportedCustomSlicePtrEntry struct {
	Tags *testTagList `mojura:"rel:tags"`
}

// TestEmbeddedInvalidTagMeta provides an invalid tagged field inside an embedded struct.
type TestEmbeddedInvalidTagMeta struct {
	Bad int `mojura:"rel:bad"`
}

type testEmbeddedInvalidTagEntry struct {
	Entry
	TestEmbeddedInvalidTagMeta
}

type benchExplicitEntry struct {
	Entry
	UserID string
	OrgID  *string
	Tags   []string
}

func (e *benchExplicitEntry) GetRelationships() (r Relationships) {
	r.Append(e.UserID)

	switch {
	case e.OrgID != nil:
		r.Append(*e.OrgID)
	default:
		r.Append()
	}

	r.Append(e.Tags...)
	return r
}

type benchTagEntry struct {
	Entry
	UserID string   `mojura:"rel:users"`
	OrgID  *string  `mojura:"rel:orgs"`
	Tags   []string `mojura:"rel:tags"`
}

// BenchTagEmbeddedMeta provides embedded tagged fields for relationship extraction benchmarks.
type BenchTagEmbeddedMeta struct {
	OrgID *string  `mojura:"rel:orgs"`
	Tags  []string `mojura:"rel:tags"`
}

type benchTagEmbeddedEntry struct {
	Entry
	UserID string `mojura:"rel:users"`
	BenchTagEmbeddedMeta
}

var benchmarkRelationshipsSink Relationships

func Test_relationshipPlan_compile(t *testing.T) {
	type testcase struct {
		name        string
		compile     func() (*relationshipPlan, error)
		wantHasTags bool
		wantBuckets []string
		wantErr     error
	}

	var tests = []testcase{
		{
			name: "no tags",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testNoTagEntry]()
			},
			wantHasTags: false,
			wantBuckets: nil,
		},
		{
			name: "ignored unsupported field",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testIgnoredFieldEntry]()
			},
			wantHasTags: false,
			wantBuckets: nil,
		},
		{
			name: "entry type skipped",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[Entry]()
			},
			wantHasTags: false,
			wantBuckets: nil,
		},
		{
			name: "pointer to entry type skipped",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[*Entry]()
			},
			wantHasTags: false,
			wantBuckets: nil,
		},
		{
			name: "non-struct type skipped",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[string]()
			},
			wantHasTags: false,
			wantBuckets: nil,
		},
		{
			name: "multiple fields same bucket deterministic order",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testMultiFieldSameBucketEntry]()
			},
			wantHasTags: true,
			wantBuckets: []string{"users", "tags"},
		},
		{
			name: "pointer type parameter",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[*testMultiFieldSameBucketEntry]()
			},
			wantHasTags: true,
			wantBuckets: []string{"users", "tags"},
		},
		{
			name: "embedded structs and Entry skipped",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmbeddedEntry]()
			},
			wantHasTags: true,
			wantBuckets: []string{"tenants", "labels", "parents", "users"},
		},
		{
			name: "unexported field with rel tag",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnexportedTaggedEntry]()
			},
			wantErr: ErrUnexportedRelationshipField,
		},
		{
			name: "unexported field with ignore tag",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnexportedIgnoredEntry]()
			},
			wantErr: ErrUnexportedRelationshipField,
		},
		{
			name: "empty bucket",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmptyBucketEntry]()
			},
			wantErr: ErrEmptyRelationshipBucket,
		},
		{
			name: "whitespace bucket",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testWhitespaceBucketEntry]()
			},
			wantErr: ErrEmptyRelationshipBucket,
		},
		{
			name: "unknown directive",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnknownDirectiveEntry]()
			},
			wantErr: ErrInvalidRelationshipTag,
		},
		{
			name: "extra comma options",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testExtraOptionEntry]()
			},
			wantErr: ErrInvalidRelationshipTag,
		},
		{
			name: "empty tag value",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmptyTagEntry]()
			},
			wantErr: ErrInvalidRelationshipTag,
		},
		{
			name: "unsupported int",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedIntEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported map",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedMapEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported struct",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedStructEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported int pointer",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedIntPtrEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported int slice",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedIntSliceEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported string slice pointer",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedStringSlicePtrEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported custom slice pointer",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testUnsupportedCustomSlicePtrEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
		{
			name: "unsupported embedded field",
			compile: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmbeddedInvalidTagEntry]()
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, err := tt.compile()
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("compile error = %v, want errors.Is(..., %v)", err, tt.wantErr)
				}

				if plan != nil {
					t.Fatalf("plan = %+v, want nil on error", plan)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected compile error: %v", err)
			}

			if plan.hasTags() != tt.wantHasTags {
				t.Fatalf("hasTags() = %v, want %v", plan.hasTags(), tt.wantHasTags)
			}

			gotBuckets := plan.buckets()
			if !slices.Equal(gotBuckets, tt.wantBuckets) {
				t.Fatalf("buckets() = %v, want %v", gotBuckets, tt.wantBuckets)
			}
		})
	}
}

func Test_relationshipPlan_hasTags(t *testing.T) {
	type testcase struct {
		name string
		plan *relationshipPlan
		want bool
	}

	emptyPlan, err := compileRelationshipPlan[testNoTagEntry]()
	if err != nil {
		t.Fatalf("compileRelationshipPlan[testNoTagEntry]() error = %v", err)
	}

	taggedPlan, err := compileRelationshipPlan[testMultiFieldSameBucketEntry]()
	if err != nil {
		t.Fatalf("compileRelationshipPlan[testMultiFieldSameBucketEntry]() error = %v", err)
	}

	var tests = []testcase{
		{
			name: "nil plan",
			plan: nil,
			want: false,
		},
		{
			name: "no tags",
			plan: emptyPlan,
			want: false,
		},
		{
			name: "with tags",
			plan: taggedPlan,
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.plan.hasTags(); got != tt.want {
				t.Fatalf("hasTags() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_relationshipPlan_buckets(t *testing.T) {
	type testcase struct {
		name string
		plan *relationshipPlan
		want []string
	}

	emptyPlan, err := compileRelationshipPlan[testNoTagEntry]()
	if err != nil {
		t.Fatalf("compileRelationshipPlan[testNoTagEntry]() error = %v", err)
	}

	taggedPlan, err := compileRelationshipPlan[testMultiFieldSameBucketEntry]()
	if err != nil {
		t.Fatalf("compileRelationshipPlan[testMultiFieldSameBucketEntry]() error = %v", err)
	}

	var tests = []testcase{
		{
			name: "nil plan",
			plan: nil,
			want: nil,
		},
		{
			name: "no tags",
			plan: emptyPlan,
			want: nil,
		},
		{
			name: "returns copy in discovery order",
			plan: taggedPlan,
			want: []string{"users", "tags"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.plan.buckets()
			if !slices.Equal(got, tt.want) {
				t.Fatalf("buckets() = %v, want %v", got, tt.want)
			}

			if len(got) > 0 {
				got[0] = "mutated"
				if after := tt.plan.buckets(); !slices.Equal(after, tt.want) {
					t.Fatalf("mutating returned slice changed plan buckets to %v, want %v", after, tt.want)
				}
			}
		})
	}
}

func Test_relationshipPlan_bind(t *testing.T) {
	type testcase struct {
		name       string
		makePlan   func() (*relationshipPlan, error)
		allBuckets []string
		val        any
		wantErr    error
		wantRels   Relationships
	}

	var tests = []testcase{
		{
			name: "nil plan",
			makePlan: func() (*relationshipPlan, error) {
				return nil, nil
			},
			allBuckets: []string{"users"},
		},
		{
			name: "plan without tags",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testNoTagEntry]()
			},
			allBuckets: []string{"users"},
			val:        testNoTagEntry{Name: "alpha"},
		},
		{
			name: "remap explicit and tag buckets into arbitrary slots",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testMultiFieldSameBucketEntry]()
			},
			allBuckets: []string{"explicit_a", "tags", "explicit_b", "users"},
			val: testMultiFieldSameBucketEntry{
				OwnerID:    "u1",
				Tags:       []string{"go", "db"},
				ReviewerID: "u2",
			},
			wantRels: Relationships{
				nil,
				Relationship{"go", "db"},
				nil,
				Relationship{"u1", "u2"},
			},
		},
		{
			name: "missing bucket returns ErrRelationshipNotFound",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testMultiFieldSameBucketEntry]()
			},
			allBuckets: []string{"users"},
			wantErr:    ErrRelationshipNotFound,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, err := tt.makePlan()
			if err != nil {
				t.Fatalf("makePlan() error = %v", err)
			}

			err = plan.bind(tt.allBuckets)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("bind() error = %v, want errors.Is(..., %v)", err, tt.wantErr)
				}

				return
			}

			if err != nil {
				t.Fatalf("unexpected bind() error: %v", err)
			}

			if tt.val != nil {
				got := plan.extract(tt.val, nil)
				assertRelationshipsEqual(t, got, tt.wantRels)
			}
		})
	}
}

func Test_relationshipPlan_extract(t *testing.T) {
	orgID := "org_1"
	customPtr := testUserID("cu_2")
	backupID := "u_3"

	type testcase struct {
		name     string
		makePlan func() (*relationshipPlan, error)
		val      any
		dst      Relationships
		want     Relationships
	}

	var tests = []testcase{
		{
			name: "supported string pointer slice and custom types",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testSupportedEntry]()
			},
			val: testSupportedEntry{
				UserID:   "u_1",
				OrgID:    &orgID,
				Tags:     []string{"t1", "t2"},
				CustomID: "cu_1",
				CustomPt: &customPtr,
				CustomSl: []testUserID{"cu_3", "cu_4"},
				TagList:  testTagList{"tl_1", "tl_2"},
				Ignored:  42,
			},
			want: Relationships{
				Relationship{"u_1"},
				Relationship{"org_1"},
				Relationship{"t1", "t2"},
				Relationship{"cu_1"},
				Relationship{"cu_2"},
				Relationship{"cu_3", "cu_4"},
				Relationship{"tl_1", "tl_2"},
			},
		},
		{
			name: "empty and nil values skipped cleanly",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testSupportedEntry]()
			},
			val: testSupportedEntry{
				UserID:   "",
				OrgID:    nil,
				Tags:     []string{"", "a", "", "b", ""},
				CustomID: "",
				CustomPt: nil,
				CustomSl: nil,
				TagList:  testTagList{"", ""},
			},
			want: Relationships{
				nil,
				nil,
				Relationship{"a", "b"},
				nil,
				nil,
				nil,
				nil,
			},
		},
		{
			name: "multiple fields same bucket deduplicated",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testMultiFieldSameBucketEntry]()
			},
			val: testMultiFieldSameBucketEntry{
				OwnerID:    "u_1",
				Tags:       []string{"go", "go", "db"},
				ReviewerID: "u_1",
				BackupID:   &backupID,
			},
			want: Relationships{
				Relationship{"u_1", "u_3"},
				Relationship{"go", "db"},
			},
		},
		{
			name: "value and pointer embedded structs non-nil",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmbeddedEntry]()
			},
			val: testEmbeddedEntry{
				Entry: Entry{ID: "entry_1"},
				TestEmbeddedValueMeta: TestEmbeddedValueMeta{
					TenantID: "ten_1",
					Labels:   []string{"l1", "", "l2"},
				},
				TestEmbeddedPtrMeta: &TestEmbeddedPtrMeta{
					ParentID: "par_1",
				},
				OwnerID: "u_1",
			},
			want: Relationships{
				Relationship{"ten_1"},
				Relationship{"l1", "l2"},
				Relationship{"par_1"},
				Relationship{"u_1"},
			},
		},
		{
			name: "pointer embedded struct nil does not panic",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testEmbeddedEntry]()
			},
			val: &testEmbeddedEntry{
				TestEmbeddedValueMeta: TestEmbeddedValueMeta{
					TenantID: "ten_1",
				},
				TestEmbeddedPtrMeta: nil,
				OwnerID:             "u_1",
			},
			want: Relationships{
				Relationship{"ten_1"},
				nil,
				nil,
				Relationship{"u_1"},
			},
		},
		{
			name: "compiled from pointer type extract from value",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[*testMultiFieldSameBucketEntry]()
			},
			val: testMultiFieldSameBucketEntry{
				OwnerID:    "u_1",
				ReviewerID: "u_2",
			},
			want: Relationships{
				Relationship{"u_1", "u_2"},
				nil,
			},
		},
		{
			name: "compiled from pointer type extract from nil pointer",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[*testMultiFieldSameBucketEntry]()
			},
			val: (*testMultiFieldSameBucketEntry)(nil),
			want: Relationships{
				nil,
				nil,
			},
		},
		{
			name: "compiled from value type extract from nil interface",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testMultiFieldSameBucketEntry]()
			},
			val: nil,
			want: Relationships{
				nil,
				nil,
			},
		},
		{
			name: "no tag struct leaves dst untouched",
			makePlan: func() (*relationshipPlan, error) {
				return compileRelationshipPlan[testNoTagEntry]()
			},
			val:  testNoTagEntry{Name: "ignored"},
			dst:  Relationships{Relationship{"explicit"}},
			want: Relationships{Relationship{"explicit"}},
		},
		{
			name: "pre-populated dst hybrid merge with deduplication and slot growth",
			makePlan: func() (*relationshipPlan, error) {
				plan, err := compileRelationshipPlan[testMultiFieldSameBucketEntry]()
				if err != nil {
					return nil, err
				}

				if err = plan.bind([]string{"explicit", "users", "tags"}); err != nil {
					return nil, err
				}

				return plan, nil
			},
			val: testMultiFieldSameBucketEntry{
				OwnerID:    "u_1",
				ReviewerID: "u_2",
				Tags:       []string{"go"},
			},
			dst: Relationships{
				Relationship{"exp_1"},
				Relationship{"u_1"},
			},
			want: Relationships{
				Relationship{"exp_1"},
				Relationship{"u_1", "u_2"},
				Relationship{"go"},
			},
		},
		{
			name: "pre-populated dst with spare capacity clears unused tail slots",
			makePlan: func() (*relationshipPlan, error) {
				plan, err := compileRelationshipPlan[testMultiFieldSameBucketEntry]()
				if err != nil {
					return nil, err
				}

				if err = plan.bind([]string{"explicit", "users", "tags"}); err != nil {
					return nil, err
				}

				return plan, nil
			},
			val: testMultiFieldSameBucketEntry{
				OwnerID: "u_1",
			},
			dst: func() Relationships {
				buf := make(Relationships, 3)
				buf[0] = Relationship{"exp_1"}
				buf[2] = Relationship{"stale"}
				return buf[:1]
			}(),
			want: Relationships{
				Relationship{"exp_1"},
				Relationship{"u_1"},
				nil,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			plan, err := tt.makePlan()
			if err != nil {
				t.Fatalf("makePlan() error = %v", err)
			}

			got := plan.extract(tt.val, tt.dst)
			assertRelationshipsEqual(t, got, tt.want)
		})
	}
}

func assertRelationshipsEqual(t *testing.T, got, want Relationships) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("len(got) = %d (%v), want %d (%v)", len(got), got, len(want), want)
	}

	for i := range want {
		if !slices.Equal(got[i], want[i]) {
			t.Fatalf("slot %d = %v, want %v", i, got[i], want[i])
		}
	}
}

func Benchmark_RelationshipExtraction_Explicit(b *testing.B) {
	orgID := "org_123"
	entry := &benchExplicitEntry{
		UserID: "user_123",
		OrgID:  &orgID,
		Tags:   []string{"alpha", "beta", "gamma"},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkRelationshipsSink = entry.GetRelationships()
	}
}

func Benchmark_RelationshipExtraction_TagPlan(b *testing.B) {
	plan, err := compileRelationshipPlan[*benchTagEntry]()
	if err != nil {
		b.Fatalf("compileRelationshipPlan error: %v", err)
	}

	if len(plan.buckets()) != 3 {
		b.Fatalf("buckets() = %v, want 3 buckets", plan.buckets())
	}

	orgID := "org_123"
	entry := &benchTagEntry{
		UserID: "user_123",
		OrgID:  &orgID,
		Tags:   []string{"alpha", "beta", "gamma"},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkRelationshipsSink = plan.extract(entry, nil)
	}
}

func Benchmark_RelationshipExtraction_TagPlan_Embedded(b *testing.B) {
	plan, err := compileRelationshipPlan[*benchTagEmbeddedEntry]()
	if err != nil {
		b.Fatalf("compileRelationshipPlan error: %v", err)
	}

	if len(plan.buckets()) != 3 {
		b.Fatalf("buckets() = %v, want 3 buckets", plan.buckets())
	}

	orgID := "org_123"
	entry := &benchTagEmbeddedEntry{
		UserID: "user_123",
		BenchTagEmbeddedMeta: BenchTagEmbeddedMeta{
			OrgID: &orgID,
			Tags:  []string{"alpha", "beta", "gamma"},
		},
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		benchmarkRelationshipsSink = plan.extract(entry, nil)
	}
}
