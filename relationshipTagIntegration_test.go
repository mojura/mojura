package mojura

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mojura/backend"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
	"github.com/mojura/mojura/filters"
)

type tagCustomID string

// TagEmbeddedDeepInnerMeta supplies depth-3 tagged fields for multi-level embedding integration tests.
type TagEmbeddedDeepInnerMeta struct {
	LeafID string `mojura:"rel:leaves" json:"leafID"`
}

// TagEmbeddedDeepMidMeta supplies depth-2 pointer-embedded fields wrapping a value-embedded struct.
type TagEmbeddedDeepMidMeta struct {
	TagEmbeddedDeepInnerMeta
	MidID string `mojura:"rel:mids" json:"midID"`
}

// TagEmbeddedDeepOuterMeta supplies depth-1 value-embedded fields wrapping a pointer-embedded struct.
type TagEmbeddedDeepOuterMeta struct {
	*TagEmbeddedDeepMidMeta
	OuterID string `mojura:"rel:outers" json:"outerID"`
}

type tagDeepEmbeddedEntry struct {
	Entry
	TagEmbeddedDeepOuterMeta
	RootID string `mojura:"rel:roots" json:"rootID"`
}

// TagEmbeddedMeta supplies embedded struct-tag relationships for integration tests.
type TagEmbeddedMeta struct {
	AuthorID string `mojura:"rel:authors" json:"authorID"`
}

type tagLifecycleEntry struct {
	Entry
	TagEmbeddedMeta

	UserID   string      `mojura:"rel:users" json:"userID"`
	OrgID    *string     `mojura:"rel:orgs" json:"orgID,omitempty"`
	TagIDs   []string    `mojura:"rel:tags" json:"tagIDs,omitempty"`
	TenantID tagCustomID `mojura:"rel:tenants" json:"tenantID"`
	Title    string      `json:"title"`
}

type tagBadDirectiveEntry struct {
	Entry

	UserID string `mojura:"foo"`
}

type tagBadOptionEntry struct {
	Entry

	UserID string `mojura:"rel:users,extra"`
}

type tagUnexportedEntry struct {
	Entry

	userID string `mojura:"rel:users"`
}

type tagEmptyBucketEntry struct {
	Entry

	UserID string `mojura:"rel:"`
}

type tagUnsupportedTypeEntry struct {
	Entry

	Count int `mojura:"rel:counts"`
}

type tagHybridDisjointEntry struct {
	Entry

	UserID   string   `mojura:"rel:users" json:"userID"`
	TagIDs   []string `mojura:"rel:tags" json:"tagIDs,omitempty"`
	Computed string   `json:"computed"`
}

func (e *tagHybridDisjointEntry) GetRelationships() (r Relationships) {
	r.Append(e.computedKey())
	return r
}

func (e *tagHybridDisjointEntry) computedKey() (key string) {
	if e.Computed == "" {
		return ""
	}

	return "computed:" + e.Computed
}

type tagHybridOverlapEntry struct {
	Entry

	UserID    string       `mojura:"rel:users" json:"userID"`
	ExtraUser string       `json:"extraUser"`
	Shared    Relationship `json:"-"`
}

func (e *tagHybridOverlapEntry) GetRelationships() (r Relationships) {
	if e.Shared != nil {
		return Relationships{e.Shared}
	}

	r.Append(e.ExtraUser)
	return r
}

type legacyExplicitEntry struct {
	Entry

	UserID string   `json:"userID"`
	TagIDs []string `json:"tagIDs,omitempty"`
}

func (e *legacyExplicitEntry) GetRelationships() (r Relationships) {
	r.Append(e.UserID)
	r.Append(e.TagIDs...)
	return r
}

func strPtr(v string) (out *string) {
	return &v
}

func assertFilteredIDs[T Value](t *testing.T, m *Mojura[T], bucket, relID string, want []string) {
	t.Helper()

	ids, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match(bucket, relID)))
	if err != nil {
		t.Fatalf("GetFilteredIDs(%q, %q) error = %v", bucket, relID, err)
	}

	if !slices.Equal(ids, want) {
		t.Fatalf("GetFilteredIDs(%q, %q) = %v, want %v", bucket, relID, ids, want)
	}
}

func assertForEachFilteredIDs[T Value](t *testing.T, m *Mojura[T], bucket, relID string, want []string) {
	t.Helper()

	var (
		got []string
		err error
	)

	err = m.ForEach(func(id string, _ T) error {
		got = append(got, id)
		return nil
	}, NewFilteringOpts(filters.Match(bucket, relID)))
	if err != nil {
		t.Fatalf("ForEach(%q, %q) error = %v", bucket, relID, err)
	}

	if !slices.Equal(got, want) {
		t.Fatalf("ForEach(%q, %q) = %v, want %v", bucket, relID, got, want)
	}

	got = nil
	err = m.ForEachID(func(id string) error {
		got = append(got, id)
		return nil
	}, NewFilteringOpts(filters.Match(bucket, relID)))
	if err != nil {
		t.Fatalf("ForEachID(%q, %q) error = %v", bucket, relID, err)
	}

	if !slices.Equal(got, want) {
		t.Fatalf("ForEachID(%q, %q) = %v, want %v", bucket, relID, got, want)
	}
}

func assertCursorMatchIDs[T Value](t *testing.T, m *Mojura[T], bucket, relID string, want []string) {
	t.Helper()

	var (
		got []string
		err error
	)

	err = m.Cursor(func(c Cursor[T]) error {
		var (
			val T
			cur error
		)

		for val, cur = c.First(); cur == nil; val, cur = c.Next() {
			got = append(got, val.GetID())
		}

		return cur
	}, filters.Match(bucket, relID))
	if err != nil {
		t.Fatalf("Cursor(%q, %q) error = %v", bucket, relID, err)
	}

	if !slices.Equal(got, want) {
		t.Fatalf("Cursor(%q, %q) = %v, want %v", bucket, relID, got, want)
	}
}

func Test_relationshipTag_Lifecycle(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("tag_lifecycle", dir)

	var (
		m   *Mojura[*tagLifecycleEntry]
		err error
	)

	if m, err = New[*tagLifecycleEntry](opts); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = m.Close()
		}
	})

	if m.relPlan == nil {
		t.Fatal("m.relPlan = nil, want compiled relationship plan")
	}

	e1, err := m.New(&tagLifecycleEntry{
		TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_1"},
		UserID:          "user_1",
		OrgID:           strPtr("org_1"),
		TagIDs:          []string{"tag_a", "tag_b"},
		TenantID:        "tenant_1",
		Title:           "first",
	})
	if err != nil {
		t.Fatalf("New(e1) failed: %v", err)
	}

	e2, err := m.Put("custom_e2", &tagLifecycleEntry{
		TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_1"},
		UserID:          "user_1",
		OrgID:           nil,
		TagIDs:          []string{"tag_b", "tag_c"},
		TenantID:        "tenant_2",
		Title:           "second",
	})
	if err != nil {
		t.Fatalf("Put(e2) failed: %v", err)
	}

	entries, _, err := m.GetFiltered(NewFilteringOpts(filters.Match("users", "user_1")))
	if err != nil {
		t.Fatalf("GetFiltered(users=user_1) error = %v", err)
	}

	if len(entries) != 2 || entries[0].ID != e1.ID || entries[1].ID != e2.ID {
		t.Fatalf("GetFiltered(users=user_1) = %v, want [%s, %s]", entries, e1.ID, e2.ID)
	}

	assertFilteredIDs(t, m, "orgs", "org_1", []string{e1.ID})
	assertFilteredIDs(t, m, "tags", "tag_a", []string{e1.ID})
	assertFilteredIDs(t, m, "tags", "tag_b", []string{e1.ID, e2.ID})
	assertFilteredIDs(t, m, "tags", "tag_c", []string{e2.ID})
	assertFilteredIDs(t, m, "tenants", "tenant_1", []string{e1.ID})
	assertFilteredIDs(t, m, "tenants", "tenant_2", []string{e2.ID})
	assertForEachFilteredIDs(t, m, "authors", "author_1", []string{e1.ID, e2.ID})
	assertCursorMatchIDs(t, m, "tags", "tag_b", []string{e1.ID, e2.ID})

	// Update UserID, OrgID (non-nil -> nil -> non-nil), TagIDs, TenantID, and embedded AuthorID.
	if _, err = m.Update(e1.ID, func(e *tagLifecycleEntry) error {
		e.UserID = "user_2"
		e.OrgID = nil
		e.TagIDs = []string{"tag_b", "tag_d"}
		e.TenantID = "tenant_3"
		e.AuthorID = "author_2"
		return nil
	}); err != nil {
		t.Fatalf("Update(e1 nil org) failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_1", []string{e2.ID})
	assertFilteredIDs(t, m, "users", "user_2", []string{e1.ID})
	assertFilteredIDs(t, m, "orgs", "org_1", nil)
	assertFilteredIDs(t, m, "tags", "tag_a", nil)
	assertFilteredIDs(t, m, "tags", "tag_b", []string{e1.ID, e2.ID})
	assertFilteredIDs(t, m, "tags", "tag_d", []string{e1.ID})
	assertFilteredIDs(t, m, "tenants", "tenant_1", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_3", []string{e1.ID})
	assertFilteredIDs(t, m, "authors", "author_1", []string{e2.ID})
	assertFilteredIDs(t, m, "authors", "author_2", []string{e1.ID})

	// Restore OrgID to a new non-nil value and clear TagIDs.
	if _, err = m.Update(e1.ID, func(e *tagLifecycleEntry) error {
		e.OrgID = strPtr("org_2")
		e.TagIDs = nil
		return nil
	}); err != nil {
		t.Fatalf("Update(e1 restore org) failed: %v", err)
	}

	assertFilteredIDs(t, m, "orgs", "org_2", []string{e1.ID})
	assertFilteredIDs(t, m, "tags", "tag_b", []string{e2.ID})
	assertFilteredIDs(t, m, "tags", "tag_d", nil)

	// Reindex: wipe the tag relationship sub-buckets and confirm Reindex rebuilds them.
	if err = m.db.Transaction(func(btxn backend.Transaction) error {
		relBkt := btxn.GetBucket(relationshipsBktKey)
		if relBkt == nil {
			return ErrNotInitialized
		}

		for _, bucket := range []string{"users", "orgs", "tags", "tenants", "authors"} {
			if delErr := relBkt.DeleteBucket([]byte(bucket)); delErr != nil {
				return delErr
			}
		}

		return nil
	}); err != nil {
		t.Fatalf("DeleteBucket(relationships sub-buckets) failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_2", nil)
	assertFilteredIDs(t, m, "orgs", "org_2", nil)
	assertFilteredIDs(t, m, "tags", "tag_b", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_3", nil)
	assertFilteredIDs(t, m, "authors", "author_2", nil)

	if err = m.Reindex(context.Background()); err != nil {
		t.Fatalf("Reindex() failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_2", []string{e1.ID})
	assertFilteredIDs(t, m, "orgs", "org_2", []string{e1.ID})
	assertFilteredIDs(t, m, "tags", "tag_b", []string{e2.ID})
	assertFilteredIDs(t, m, "tenants", "tenant_3", []string{e1.ID})
	assertFilteredIDs(t, m, "authors", "author_2", []string{e1.ID})

	// Close and reopen with zero explicit relationship names.
	if err = m.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	closed = true
	if m, err = New[*tagLifecycleEntry](opts); err != nil {
		t.Fatalf("reopen New() failed: %v", err)
	}

	closed = false
	assertFilteredIDs(t, m, "users", "user_2", []string{e1.ID})
	assertFilteredIDs(t, m, "orgs", "org_2", []string{e1.ID})
	assertFilteredIDs(t, m, "tags", "tag_c", []string{e2.ID})

	// Mutations after reopen update and delete reverse indexes cleanly.
	if _, err = m.Update(e2.ID, func(e *tagLifecycleEntry) error {
		e.UserID = "user_3"
		e.TagIDs = []string{"tag_e"}
		return nil
	}); err != nil {
		t.Fatalf("post-reopen Update(e2) failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_1", nil)
	assertFilteredIDs(t, m, "users", "user_3", []string{e2.ID})
	assertFilteredIDs(t, m, "tags", "tag_b", nil)
	assertFilteredIDs(t, m, "tags", "tag_e", []string{e2.ID})

	if _, err = m.Delete(e1.ID); err != nil {
		t.Fatalf("Delete(e1) failed: %v", err)
	}

	if _, err = m.Delete(e2.ID); err != nil {
		t.Fatalf("Delete(e2) failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_2", nil)
	assertFilteredIDs(t, m, "users", "user_3", nil)
	assertFilteredIDs(t, m, "orgs", "org_2", nil)
	assertFilteredIDs(t, m, "tags", "tag_e", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_2", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_3", nil)
	assertFilteredIDs(t, m, "authors", "author_1", nil)
	assertFilteredIDs(t, m, "authors", "author_2", nil)

	if err = m.ReadTransaction(context.Background(), func(txn *Transaction[*tagLifecycleEntry]) error {
		for _, bucket := range []string{"users", "orgs", "tags", "tenants", "authors"} {
			bkt, bktErr := txn.getRelationshipBucket([]byte(bucket))
			if bktErr != nil {
				return bktErr
			}

			if hasEntries(bkt) {
				return fmt.Errorf("relationship bucket %q still has entries after Delete", bucket)
			}
		}

		return nil
	}); err != nil {
		t.Fatalf("post-delete bucket verification failed: %v", err)
	}
}

func Test_relationshipTag_StartupFailFast(t *testing.T) {
	type testcase struct {
		name    string
		open    func(Opts) error
		wantErr error
	}

	var tests = []testcase{
		{
			name: "invalid directive tag",
			open: func(opts Opts) error {
				m, err := New[*tagBadDirectiveEntry](opts)
				if m != nil {
					_ = m.Close()
				}
				return err
			},
			wantErr: ErrInvalidRelationshipTag,
		},
		{
			name: "invalid tag option",
			open: func(opts Opts) error {
				m, err := New[*tagBadOptionEntry](opts)
				if m != nil {
					_ = m.Close()
				}
				return err
			},
			wantErr: ErrInvalidRelationshipTag,
		},
		{
			name: "unexported tagged field",
			open: func(opts Opts) error {
				m, err := New[*tagUnexportedEntry](opts)
				if m != nil {
					_ = m.Close()
				}
				return err
			},
			wantErr: ErrUnexportedRelationshipField,
		},
		{
			name: "empty relationship bucket",
			open: func(opts Opts) error {
				m, err := New[*tagEmptyBucketEntry](opts)
				if m != nil {
					_ = m.Close()
				}
				return err
			},
			wantErr: ErrEmptyRelationshipBucket,
		},
		{
			name: "unsupported field type",
			open: func(opts Opts) error {
				m, err := New[*tagUnsupportedTypeEntry](opts)
				if m != nil {
					_ = m.Close()
				}
				return err
			},
			wantErr: ErrUnsupportedRelationshipFieldType,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			opts := MakeOpts("fail_fast", dir)

			err := tt.open(opts)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("New() error = %v, want %v", err, tt.wantErr)
			}

			entries, readErr := os.ReadDir(dir)
			if readErr != nil {
				t.Fatalf("ReadDir(%q) failed: %v", dir, readErr)
			}

			if len(entries) != 0 {
				t.Fatalf("expected no storage files in %q on startup failure, found %d", dir, len(entries))
			}
		})
	}
}

func Test_relationshipTag_HybridCoexistence(t *testing.T) {
	t.Run("disjoint explicit computed and auto-discovered tag buckets", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("hybrid_disjoint", dir)

		m, err := New[*tagHybridDisjointEntry](opts, "computed")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		e1, err := m.New(&tagHybridDisjointEntry{
			UserID:   "user_1",
			TagIDs:   []string{"tag_a", "tag_b"},
			Computed: "alpha",
		})
		if err != nil {
			t.Fatalf("New(e1) failed: %v", err)
		}

		e2, err := m.Put("put_e2", &tagHybridDisjointEntry{
			UserID:   "user_2",
			TagIDs:   []string{"tag_b"},
			Computed: "beta",
		})
		if err != nil {
			t.Fatalf("Put(e2) failed: %v", err)
		}

		assertFilteredIDs(t, m, "computed", "computed:alpha", []string{e1.ID})
		assertFilteredIDs(t, m, "computed", "computed:beta", []string{e2.ID})
		assertFilteredIDs(t, m, "users", "user_1", []string{e1.ID})
		assertFilteredIDs(t, m, "tags", "tag_b", []string{e1.ID, e2.ID})

		if _, err = m.Update(e1.ID, func(e *tagHybridDisjointEntry) error {
			e.UserID = "user_3"
			e.TagIDs = []string{"tag_c"}
			e.Computed = "gamma"
			return nil
		}); err != nil {
			t.Fatalf("Update(e1) failed: %v", err)
		}

		assertFilteredIDs(t, m, "computed", "computed:alpha", nil)
		assertFilteredIDs(t, m, "computed", "computed:gamma", []string{e1.ID})
		assertFilteredIDs(t, m, "users", "user_1", nil)
		assertFilteredIDs(t, m, "users", "user_3", []string{e1.ID})
		assertFilteredIDs(t, m, "tags", "tag_a", nil)
		assertFilteredIDs(t, m, "tags", "tag_b", []string{e2.ID})
		assertFilteredIDs(t, m, "tags", "tag_c", []string{e1.ID})

		if _, err = m.Delete(e1.ID); err != nil {
			t.Fatalf("Delete(e1) failed: %v", err)
		}

		assertFilteredIDs(t, m, "computed", "computed:gamma", nil)
		assertFilteredIDs(t, m, "users", "user_3", nil)
		assertFilteredIDs(t, m, "tags", "tag_c", nil)
	})

	t.Run("overlapping bucket merges without duplicates or shared slice mutation", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("hybrid_overlap", dir)

		m, err := New[*tagHybridOverlapEntry](opts, "users")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		shared := make(Relationship, 1, 4)
		shared[0] = "extra_1"

		e1, err := m.New(&tagHybridOverlapEntry{
			UserID:    "user_1",
			ExtraUser: "extra_1",
			Shared:    shared,
		})
		if err != nil {
			t.Fatalf("New(e1) failed: %v", err)
		}

		// Verify extractWithBase did not append into shared's spare capacity.
		if len(shared) != 1 || cap(shared) != 4 || shared[:2][1] != "" {
			t.Fatalf("shared slice mutated: len=%d cap=%d window=%q", len(shared), cap(shared), shared[:2])
		}

		e2, err := m.Put("dup_same_id", &tagHybridOverlapEntry{
			UserID:    "extra_1",
			ExtraUser: "extra_1",
		})
		if err != nil {
			t.Fatalf("Put(e2) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_1", []string{e1.ID})
		assertFilteredIDs(t, m, "users", "extra_1", []string{e1.ID, e2.ID})

		if _, err = m.Update(e1.ID, func(e *tagHybridOverlapEntry) error {
			e.UserID = "user_2"
			e.ExtraUser = "extra_2"
			return nil
		}); err != nil {
			t.Fatalf("Update(e1) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_1", nil)
		assertFilteredIDs(t, m, "users", "extra_1", []string{e2.ID})
		assertFilteredIDs(t, m, "users", "user_2", []string{e1.ID})
		assertFilteredIDs(t, m, "users", "extra_2", []string{e1.ID})
	})
}

func Test_relationshipTag_LegacyBackwardCompatibility(t *testing.T) {
	t.Run("mismatched explicit relationship counts fail", func(t *testing.T) {
		type testcase struct {
			name string
			rels []string
		}

		var tests = []testcase{
			{
				name: "too few explicit relationships",
				rels: []string{"users"},
			},
			{
				name: "too many explicit relationships",
				rels: []string{"users", "tags", "extra"},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				dir := t.TempDir()
				opts := MakeOpts("legacy_err", dir)

				m, err := New[*legacyExplicitEntry](opts, tt.rels...)
				if !errors.Is(err, ErrInvalidNumberOfRelationships) {
					if m != nil {
						_ = m.Close()
					}
					t.Fatalf("New() error = %v, want ErrInvalidNumberOfRelationships", err)
				}
			})
		}
	})

	t.Run("matching explicit relationships use legacy path with nil relPlan", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("legacy_ok", dir)

		m, err := New[*legacyExplicitEntry](opts, "users", "tags")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		if m.relPlan != nil {
			t.Fatalf("m.relPlan = %v, want nil for untagged struct", m.relPlan)
		}

		created, err := m.New(&legacyExplicitEntry{
			UserID: "user_1",
			TagIDs: []string{"tag_a", "tag_b"},
		})
		if err != nil {
			t.Fatalf("New(entry) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_1", []string{created.ID})
		assertFilteredIDs(t, m, "tags", "tag_a", []string{created.ID})

		if _, err = m.Update(created.ID, func(e *legacyExplicitEntry) error {
			e.UserID = "user_2"
			e.TagIDs = []string{"tag_c"}
			return nil
		}); err != nil {
			t.Fatalf("Update() failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_1", nil)
		assertFilteredIDs(t, m, "users", "user_2", []string{created.ID})
		assertFilteredIDs(t, m, "tags", "tag_a", nil)
		assertFilteredIDs(t, m, "tags", "tag_c", []string{created.ID})

		if _, err = m.Delete(created.ID); err != nil {
			t.Fatalf("Delete() failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_2", nil)
		assertFilteredIDs(t, m, "tags", "tag_c", nil)
	})
}

func Test_relationshipTag_ConcurrentWorkload(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("tag_concurrent", dir)

	m, err := New[*tagLifecycleEntry](opts)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	const (
		numWorkers = 6
		numIters   = 20
		numReaders = 4
	)

	var (
		wg   sync.WaitGroup
		errs = make(chan error, numWorkers*numIters+numReaders*numIters)
	)

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			for i := 0; i < numIters; i++ {
				id := fmt.Sprintf("w%d_%d", worker, i%5)
				userID := fmt.Sprintf("user_%d", worker)
				org := fmt.Sprintf("org_%d", i%3)

				_, putErr := m.Put(id, &tagLifecycleEntry{
					TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: userID},
					UserID:          userID,
					OrgID:           &org,
					TagIDs:          []string{"tag_shared", fmt.Sprintf("tag_%d", i%4)},
					TenantID:        tagCustomID(fmt.Sprintf("tenant_%d", worker%2)),
				})
				if putErr != nil {
					errs <- fmt.Errorf("Put(%q): %w", id, putErr)
					return
				}

				_, updErr := m.Update(id, func(e *tagLifecycleEntry) error {
					e.UserID = fmt.Sprintf("user_%d_v2", worker)
					if i%2 == 0 {
						e.OrgID = nil
					}
					e.TagIDs = []string{"tag_shared", fmt.Sprintf("tag_%d", (i+1)%4)}
					return nil
				})
				if updErr != nil && !errors.Is(updErr, ErrEntryNotFound) {
					errs <- fmt.Errorf("Update(%q): %w", id, updErr)
					return
				}

				if i%3 == 0 {
					if _, delErr := m.Delete(id); delErr != nil && !errors.Is(delErr, ErrEntryNotFound) {
						errs <- fmt.Errorf("Delete(%q): %w", id, delErr)
						return
					}
				}
			}
		}(w)
	}

	for r := 0; r < numReaders; r++ {
		wg.Add(1)
		go func(reader int) {
			defer wg.Done()

			for i := 0; i < numIters; i++ {
				if _, _, readErr := m.GetFilteredIDs(NewFilteringOpts(filters.Match("tags", "tag_shared"))); readErr != nil {
					errs <- fmt.Errorf("GetFilteredIDs(tags): %w", readErr)
					return
				}

				userKey := fmt.Sprintf("user_%d_v2", (reader+i)%numWorkers)
				if readErr := m.ForEachID(func(string) error {
					return nil
				}, NewFilteringOpts(filters.Match("users", userKey))); readErr != nil {
					errs <- fmt.Errorf("ForEachID(users): %w", readErr)
					return
				}

				if curErr := m.Cursor(func(c Cursor[*tagLifecycleEntry]) error {
					var (
						v   *tagLifecycleEntry
						err error
					)

					for v, err = c.First(); err == nil; v, err = c.Next() {
						_ = v.GetID()
					}

					return err
				}, filters.Match("tenants", "tenant_0")); curErr != nil {
					errs <- fmt.Errorf("Cursor(tenants): %w", curErr)
					return
				}
			}
		}(r)
	}

	wg.Wait()
	close(errs)

	for runErr := range errs {
		t.Fatal(runErr)
	}

	// Verify final reverse index state matches a clean Reindex().
	before := make(map[string][]string)
	for _, user := range []string{"user_0_v2", "user_1_v2", "user_2_v2", "user_3_v2", "user_4_v2", "user_5_v2"} {
		ids, _, getErr := m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", user)))
		if getErr != nil {
			t.Fatalf("GetFilteredIDs(%q) failed: %v", user, getErr)
		}

		before[user] = ids
	}

	if err = m.Reindex(context.Background()); err != nil {
		t.Fatalf("Reindex() failed: %v", err)
	}

	for user, want := range before {
		assertFilteredIDs(t, m, "users", user, want)
	}
}

func Test_relationshipTag_Batch(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("tag_batch", dir)

	m, err := New[*tagLifecycleEntry](opts)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	seeded, err := m.New(&tagLifecycleEntry{
		TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_seed"},
		UserID:          "user_seed",
		OrgID:           strPtr("org_seed"),
		TagIDs:          []string{"tag_seed", "tag_shared"},
		TenantID:        "tenant_seed",
	})
	if err != nil {
		t.Fatalf("seed New() failed: %v", err)
	}

	var (
		batchCreated *tagLifecycleEntry
		wg           sync.WaitGroup
		errs         = make(chan error, 3)
	)

	wg.Add(3)
	go func() {
		defer wg.Done()
		errs <- m.Batch(context.Background(), func(txn *Transaction[*tagLifecycleEntry]) (batchErr error) {
			if batchCreated, batchErr = txn.New(&tagLifecycleEntry{
				TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_b1"},
				UserID:          "user_b1",
				OrgID:           strPtr("org_b1"),
				TagIDs:          []string{"tag_b1", "tag_shared"},
				TenantID:        "tenant_b1",
			}); batchErr != nil {
				return batchErr
			}

			if _, batchErr = txn.Put("batch_put_keep", &tagLifecycleEntry{
				TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_b2"},
				UserID:          "user_b2",
				TagIDs:          []string{"tag_b2"},
				TenantID:        "tenant_b2",
			}); batchErr != nil {
				return batchErr
			}

			_, batchErr = txn.Update("batch_put_keep", func(e *tagLifecycleEntry) error {
				e.UserID = "user_b2_updated"
				e.OrgID = strPtr("org_b2")
				e.TagIDs = []string{"tag_b2_updated", "tag_shared"}
				return nil
			})
			return batchErr
		})
	}()

	go func() {
		defer wg.Done()
		errs <- m.Batch(context.Background(), func(txn *Transaction[*tagLifecycleEntry]) (batchErr error) {
			if _, batchErr = txn.Put("batch_put_del", &tagLifecycleEntry{
				TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_del"},
				UserID:          "user_del",
				TagIDs:          []string{"tag_del"},
				TenantID:        "tenant_del",
			}); batchErr != nil {
				return batchErr
			}

			_, batchErr = txn.Delete("batch_put_del")
			return batchErr
		})
	}()

	go func() {
		defer wg.Done()
		errs <- m.Batch(context.Background(), func(txn *Transaction[*tagLifecycleEntry]) (batchErr error) {
			_, batchErr = txn.Delete(seeded.ID)
			return batchErr
		})
	}()

	wg.Wait()
	close(errs)

	for batchErr := range errs {
		if batchErr != nil {
			t.Fatalf("Batch() failed: %v", batchErr)
		}
	}

	assertFilteredIDs(t, m, "users", "user_seed", nil)
	assertFilteredIDs(t, m, "orgs", "org_seed", nil)
	assertFilteredIDs(t, m, "tags", "tag_seed", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_seed", nil)
	assertFilteredIDs(t, m, "authors", "author_seed", nil)

	assertFilteredIDs(t, m, "users", "user_del", nil)
	assertFilteredIDs(t, m, "tags", "tag_del", nil)
	assertFilteredIDs(t, m, "tenants", "tenant_del", nil)

	assertFilteredIDs(t, m, "users", "user_b1", []string{batchCreated.ID})
	assertFilteredIDs(t, m, "orgs", "org_b1", []string{batchCreated.ID})
	assertFilteredIDs(t, m, "tags", "tag_b1", []string{batchCreated.ID})
	assertFilteredIDs(t, m, "tenants", "tenant_b1", []string{batchCreated.ID})
	assertFilteredIDs(t, m, "authors", "author_b1", []string{batchCreated.ID})

	assertFilteredIDs(t, m, "users", "user_b2", nil)
	assertFilteredIDs(t, m, "users", "user_b2_updated", []string{"batch_put_keep"})
	assertFilteredIDs(t, m, "orgs", "org_b2", []string{"batch_put_keep"})
	assertFilteredIDs(t, m, "tags", "tag_b2", nil)
	assertFilteredIDs(t, m, "tags", "tag_b2_updated", []string{"batch_put_keep"})
	assertFilteredIDs(t, m, "tags", "tag_shared", []string{batchCreated.ID, "batch_put_keep"})
}

func Test_relationshipTag_HistoryReplayAndMirror(t *testing.T) {
	t.Run("one-shot Kiroku replay of TypeWrite and TypeDelete maintains reverse indexes", func(t *testing.T) {
		sourceDir := t.TempDir()
		primaryDir := t.TempDir()
		replayDir := t.TempDir()

		src1, err := kiroku.NewIOSource(sourceDir)
		if err != nil {
			t.Fatalf("NewIOSource(1) failed: %v", err)
		}

		opts1 := MakeOpts("tag_replay", primaryDir)
		opts1.Source = src1
		m1, err := New[*tagLifecycleEntry](opts1)
		if err != nil {
			t.Fatalf("New(1) failed: %v", err)
		}

		e1, err := m1.New(&tagLifecycleEntry{
			TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_1"},
			UserID:          "user_old",
			OrgID:           strPtr("org_old"),
			TagIDs:          []string{"tag_old", "tag_shared"},
			TenantID:        "tenant_1",
		})
		if err != nil {
			_ = m1.Close()
			t.Fatalf("New(e1) failed: %v", err)
		}

		e2, err := m1.Put("replay_del", &tagLifecycleEntry{
			TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_del"},
			UserID:          "user_del",
			OrgID:           strPtr("org_del"),
			TagIDs:          []string{"tag_del", "tag_shared"},
			TenantID:        "tenant_del",
		})
		if err != nil {
			_ = m1.Close()
			t.Fatalf("Put(e2) failed: %v", err)
		}

		if _, err = m1.Update(e1.ID, func(e *tagLifecycleEntry) error {
			e.AuthorID = "author_new"
			e.UserID = "user_new"
			e.OrgID = strPtr("org_new")
			e.TagIDs = []string{"tag_new", "tag_shared"}
			return nil
		}); err != nil {
			_ = m1.Close()
			t.Fatalf("Update(e1) failed: %v", err)
		}

		if _, err = m1.Delete(e2.ID); err != nil {
			_ = m1.Close()
			t.Fatalf("Delete(e2) failed: %v", err)
		}

		if err = m1.Close(); err != nil {
			t.Fatalf("Close(1) failed: %v", err)
		}

		src2, err := kiroku.NewIOSource(sourceDir)
		if err != nil {
			t.Fatalf("NewIOSource(2) failed: %v", err)
		}

		opts2 := MakeOpts("tag_replay", replayDir)
		opts2.Source = src2
		m2, err := New[*tagLifecycleEntry](opts2)
		if err != nil {
			t.Fatalf("New(2) failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m2.Close()
		})

		if exists, exErr := m2.Exists(e2.ID); exErr != nil || exists {
			t.Fatalf("Exists(%q) after replay = (%v, %v), want (false, nil)", e2.ID, exists, exErr)
		}

		got1, err := m2.Get(e1.ID)
		if err != nil {
			t.Fatalf("Get(%q) after replay failed: %v", e1.ID, err)
		}

		if got1.UserID != "user_new" || got1.AuthorID != "author_new" {
			t.Fatalf("Get(%q) after replay = %+v, want updated user/author", e1.ID, got1)
		}

		assertFilteredIDs(t, m2, "users", "user_old", nil)
		assertFilteredIDs(t, m2, "users", "user_del", nil)
		assertFilteredIDs(t, m2, "users", "user_new", []string{e1.ID})
		assertFilteredIDs(t, m2, "orgs", "org_old", nil)
		assertFilteredIDs(t, m2, "orgs", "org_del", nil)
		assertFilteredIDs(t, m2, "orgs", "org_new", []string{e1.ID})
		assertFilteredIDs(t, m2, "tags", "tag_old", nil)
		assertFilteredIDs(t, m2, "tags", "tag_del", nil)
		assertFilteredIDs(t, m2, "tags", "tag_new", []string{e1.ID})
		assertFilteredIDs(t, m2, "tags", "tag_shared", []string{e1.ID})
		assertFilteredIDs(t, m2, "authors", "author_1", nil)
		assertFilteredIDs(t, m2, "authors", "author_del", nil)
		assertFilteredIDs(t, m2, "authors", "author_new", []string{e1.ID})
		assertFilteredIDs(t, m2, "tenants", "tenant_del", nil)
		assertFilteredIDs(t, m2, "tenants", "tenant_1", []string{e1.ID})
	})

	t.Run("live mirror consumes TypeWrite and TypeDelete chunks", func(t *testing.T) {
		sourceDir := t.TempDir()
		primaryDir := t.TempDir()
		mirrorDir := t.TempDir()

		src, err := kiroku.NewIOSource(sourceDir)
		if err != nil {
			t.Fatalf("NewIOSource() failed: %v", err)
		}

		primaryOpts := MakeOpts("tag_mirror", primaryDir)
		primaryOpts.Source = src
		primary, err := New[*tagLifecycleEntry](primaryOpts)
		if err != nil {
			t.Fatalf("New(primary) failed: %v", err)
		}

		t.Cleanup(func() {
			_ = primary.Close()
		})

		kept, err := primary.New(&tagLifecycleEntry{
			TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_keep"},
			UserID:          "user_keep",
			OrgID:           strPtr("org_keep"),
			TagIDs:          []string{"tag_keep", "tag_shared"},
			TenantID:        "tenant_keep",
		})
		if err != nil {
			t.Fatalf("primary.New(kept) failed: %v", err)
		}

		removed, err := primary.Put("mirror_del", &tagLifecycleEntry{
			TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_rm"},
			UserID:          "user_rm",
			TagIDs:          []string{"tag_rm", "tag_shared"},
			TenantID:        "tenant_rm",
		})
		if err != nil {
			t.Fatalf("primary.Put(removed) failed: %v", err)
		}

		if _, err = primary.Delete(removed.ID); err != nil {
			t.Fatalf("primary.Delete(removed) failed: %v", err)
		}

		syncedCh := make(chan struct{})
		var (
			once        sync.Once
			sawWrite    bool
			sawDelete   bool
			callbackMux sync.Mutex
		)

		mirrorOpts := MakeOpts("tag_mirror", mirrorDir)
		mirrorOpts.IsMirror = true
		mirrorOpts.Source = src
		mirrorOpts.EndOfResultsDelay = 20 * time.Millisecond
		mirrorOpts.ErrorDelay = 20 * time.Millisecond
		mirrorOpts.OnImport = func(_ kiroku.Type, ar *action.Reader) {
			callbackMux.Lock()
			defer callbackMux.Unlock()

			_ = ar.ForEach(func(a action.Action) error {
				switch {
				case a.Type == action.TypeWrite && string(a.Key) == kept.ID:
					sawWrite = true
				case a.Type == action.TypeDelete && string(a.Key) == removed.ID:
					sawDelete = true
				}

				return nil
			})

			if sawWrite && sawDelete {
				once.Do(func() {
					close(syncedCh)
				})
			}
		}

		mirror, err := New[*tagLifecycleEntry](mirrorOpts)
		if err != nil {
			t.Fatalf("New(mirror) failed: %v", err)
		}

		t.Cleanup(func() {
			_ = mirror.Close()
		})

		select {
		case <-syncedCh:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for mirror to sync TypeWrite and TypeDelete chunks")
		}

		if _, writeErr := mirror.New(&tagLifecycleEntry{UserID: "blocked"}); !errors.Is(writeErr, ErrMirrorCannotPerformWriteActions) {
			t.Fatalf("mirror.New() error = %v, want ErrMirrorCannotPerformWriteActions", writeErr)
		}

		if exists, exErr := mirror.Exists(removed.ID); exErr != nil || exists {
			t.Fatalf("mirror.Exists(%q) = (%v, %v), want (false, nil)", removed.ID, exists, exErr)
		}

		assertFilteredIDs(t, mirror, "users", "user_keep", []string{kept.ID})
		assertFilteredIDs(t, mirror, "users", "user_rm", nil)
		assertFilteredIDs(t, mirror, "tags", "tag_shared", []string{kept.ID})
		assertFilteredIDs(t, mirror, "tags", "tag_rm", nil)
		assertFilteredIDs(t, mirror, "authors", "author_keep", []string{kept.ID})
		assertFilteredIDs(t, mirror, "authors", "author_rm", nil)
	})
}

func Test_relationshipTag_MultiEntryAndMultiFilter(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("tag_multifilter", dir)

	m, err := New[*tagLifecycleEntry](opts)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	e0, err := m.New(&tagLifecycleEntry{
		UserID: "user_shared",
		OrgID:  strPtr("org_1"),
		TagIDs: []string{"tag_go", "tag_db"},
	})
	if err != nil {
		t.Fatalf("New(e0) failed: %v", err)
	}

	e1, err := m.New(&tagLifecycleEntry{
		UserID: "user_shared",
		OrgID:  nil,
		TagIDs: []string{"tag_go", "tag_fast"},
	})
	if err != nil {
		t.Fatalf("New(e1) failed: %v", err)
	}

	e2, err := m.New(&tagLifecycleEntry{
		UserID: "user_shared",
		OrgID:  strPtr("org_1"),
		TagIDs: []string{"tag_go", "tag_db", "tag_fast"},
	})
	if err != nil {
		t.Fatalf("New(e2) failed: %v", err)
	}

	e3, err := m.New(&tagLifecycleEntry{
		UserID: "user_shared",
		OrgID:  strPtr("org_2"),
		TagIDs: []string{"tag_db"},
	})
	if err != nil {
		t.Fatalf("New(e3) failed: %v", err)
	}

	e4, err := m.New(&tagLifecycleEntry{
		UserID: "user_other",
		OrgID:  strPtr("org_1"),
		TagIDs: []string{"tag_go"},
	})
	if err != nil {
		t.Fatalf("New(e4) failed: %v", err)
	}

	// Intersecting filters: Match(users) + Match(tags).
	ids, _, err := m.GetFilteredIDs(NewFilteringOpts(
		filters.Match("users", "user_shared"),
		filters.Match("tags", "tag_go"),
	))
	if err != nil {
		t.Fatalf("GetFilteredIDs(users+tags) failed: %v", err)
	}

	if !slices.Equal(ids, []string{e0.ID, e1.ID, e2.ID}) {
		t.Fatalf("GetFilteredIDs(users+tags) = %v, want [%s %s %s]", ids, e0.ID, e1.ID, e2.ID)
	}

	// InverseMatch as secondary filter.
	ids, _, err = m.GetFilteredIDs(NewFilteringOpts(
		filters.Match("users", "user_shared"),
		filters.InverseMatch("tags", "tag_db"),
	))
	if err != nil {
		t.Fatalf("GetFilteredIDs(users + InverseMatch(tags)) failed: %v", err)
	}

	if !slices.Equal(ids, []string{e1.ID}) {
		t.Fatalf("GetFilteredIDs(users + InverseMatch(tags)) = %v, want [%s]", ids, e1.ID)
	}

	// Reverse + Limit + LastID pagination across shared keys.
	page1Opts := NewFilteringOpts(
		filters.Match("users", "user_shared"),
		filters.Match("tags", "tag_go"),
	)
	page1Opts.Reverse = true
	page1Opts.Limit = 2

	page1, lastID, err := m.GetFilteredIDs(page1Opts)
	if err != nil {
		t.Fatalf("GetFilteredIDs(page1) failed: %v", err)
	}

	if !slices.Equal(page1, []string{e2.ID, e1.ID}) || lastID == "" {
		t.Fatalf("page1 = (%v, %q), want ([%s %s], non-empty lastID)", page1, lastID, e2.ID, e1.ID)
	}

	page2Opts := NewFilteringOpts(
		filters.Match("users", "user_shared"),
		filters.Match("tags", "tag_go"),
	)
	page2Opts.Reverse = true
	page2Opts.Limit = 2
	page2Opts.LastID = lastID

	page2, _, err := m.GetFilteredIDs(page2Opts)
	if err != nil {
		t.Fatalf("GetFilteredIDs(page2) failed: %v", err)
	}

	if !slices.Equal(page2, []string{e0.ID}) {
		t.Fatalf("page2 = %v, want [%s]", page2, e0.ID)
	}

	// Delete one sibling entry and verify siblings remain indexed.
	if _, err = m.Delete(e1.ID); err != nil {
		t.Fatalf("Delete(e1) failed: %v", err)
	}

	assertFilteredIDs(t, m, "users", "user_shared", []string{e0.ID, e2.ID, e3.ID})
	assertFilteredIDs(t, m, "tags", "tag_go", []string{e0.ID, e2.ID, e4.ID})
	assertFilteredIDs(t, m, "tags", "tag_fast", []string{e2.ID})

	ids, _, err = m.GetFilteredIDs(NewFilteringOpts(
		filters.Match("users", "user_shared"),
		filters.InverseMatch("tags", "tag_db"),
	))
	if err != nil {
		t.Fatalf("GetFilteredIDs(after delete) failed: %v", err)
	}

	if len(ids) != 0 {
		t.Fatalf("GetFilteredIDs(after delete) = %v, want empty", ids)
	}
}

func Test_relationshipTag_StartupAndHybridEdgeCases(t *testing.T) {
	t.Run("resolveRelationships failures do not mutate storage", func(t *testing.T) {
		type testcase struct {
			name string
			open func(Opts) error
		}

		var tests = []testcase{
			{
				name: "baseLen greater than explicit on hybrid struct",
				open: func(opts Opts) error {
					m, err := New[*tagHybridDisjointEntry](opts)
					if m != nil {
						_ = m.Close()
					}
					return err
				},
			},
			{
				name: "unknown extra explicit bucket on pure tagged struct",
				open: func(opts Opts) error {
					m, err := New[*tagLifecycleEntry](opts, "unknown_bucket")
					if m != nil {
						_ = m.Close()
					}
					return err
				},
			},
			{
				name: "unknown extra explicit bucket on hybrid tagged struct",
				open: func(opts Opts) error {
					m, err := New[*tagHybridDisjointEntry](opts, "computed", "unknown_bucket")
					if m != nil {
						_ = m.Close()
					}
					return err
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				dir := t.TempDir()
				opts := MakeOpts("resolve_fail", dir)

				err := tt.open(opts)
				if !errors.Is(err, ErrInvalidNumberOfRelationships) {
					t.Fatalf("New() error = %v, want ErrInvalidNumberOfRelationships", err)
				}

				entries, readErr := os.ReadDir(dir)
				if readErr != nil {
					t.Fatalf("ReadDir(%q) failed: %v", dir, readErr)
				}

				if len(entries) != 0 {
					t.Fatalf("expected no storage files in %q on startup failure, found %d", dir, len(entries))
				}
			})
		}
	})

	t.Run("zero base slots with explicit tag bucket auto-discovers remaining buckets", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("explicit_plus_auto", dir)

		m, err := New[*tagLifecycleEntry](opts, "users")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		created, err := m.New(&tagLifecycleEntry{
			TagEmbeddedMeta: TagEmbeddedMeta{AuthorID: "author_1"},
			UserID:          "user_1",
			TagIDs:          []string{"tag_a"},
		})
		if err != nil {
			t.Fatalf("New(entry) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_1", []string{created.ID})
		assertFilteredIDs(t, m, "tags", "tag_a", []string{created.ID})
		assertFilteredIDs(t, m, "authors", "author_1", []string{created.ID})
	})

	t.Run("duplicate explicit buckets alongside tags", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("dup_explicit", dir)

		m, err := New[*tagHybridDisjointEntry](opts, "computed", "users", "users")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		created, err := m.New(&tagHybridDisjointEntry{
			UserID:   "user_dup",
			TagIDs:   []string{"tag_dup"},
			Computed: "comp_1",
		})
		if err != nil {
			t.Fatalf("New(entry) failed: %v", err)
		}

		assertFilteredIDs(t, m, "computed", "computed:comp_1", []string{created.ID})
		assertFilteredIDs(t, m, "users", "user_dup", []string{created.ID})
		assertFilteredIDs(t, m, "tags", "tag_dup", []string{created.ID})

		if _, err = m.Update(created.ID, func(e *tagHybridDisjointEntry) error {
			e.UserID = "user_dup_2"
			e.TagIDs = []string{"tag_dup_2"}
			return nil
		}); err != nil {
			t.Fatalf("Update(entry) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_dup", nil)
		assertFilteredIDs(t, m, "users", "user_dup_2", []string{created.ID})
		assertFilteredIDs(t, m, "tags", "tag_dup", nil)
		assertFilteredIDs(t, m, "tags", "tag_dup_2", []string{created.ID})

		if _, err = m.Delete(created.ID); err != nil {
			t.Fatalf("Delete(entry) failed: %v", err)
		}

		assertFilteredIDs(t, m, "users", "user_dup_2", nil)
		assertFilteredIDs(t, m, "tags", "tag_dup_2", nil)
	})

	t.Run("deep embedded struct lifecycle toggling intermediate pointer", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("deep_embedded", dir)

		m, err := New[*tagDeepEmbeddedEntry](opts)
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		t.Cleanup(func() {
			_ = m.Close()
		})

		e, err := m.Put("deep_1", &tagDeepEmbeddedEntry{
			TagEmbeddedDeepOuterMeta: TagEmbeddedDeepOuterMeta{
				TagEmbeddedDeepMidMeta: &TagEmbeddedDeepMidMeta{
					TagEmbeddedDeepInnerMeta: TagEmbeddedDeepInnerMeta{LeafID: "leaf_1"},
					MidID:                    "mid_1",
				},
				OuterID: "outer_1",
			},
			RootID: "root_1",
		})
		if err != nil {
			t.Fatalf("Put() failed: %v", err)
		}

		assertFilteredIDs(t, m, "leaves", "leaf_1", []string{e.ID})
		assertFilteredIDs(t, m, "mids", "mid_1", []string{e.ID})
		assertFilteredIDs(t, m, "outers", "outer_1", []string{e.ID})
		assertFilteredIDs(t, m, "roots", "root_1", []string{e.ID})

		if _, err = m.Update(e.ID, func(cur *tagDeepEmbeddedEntry) error {
			cur.TagEmbeddedDeepMidMeta = nil
			return nil
		}); err != nil {
			t.Fatalf("Update(nil intermediate) failed: %v", err)
		}

		assertFilteredIDs(t, m, "leaves", "leaf_1", nil)
		assertFilteredIDs(t, m, "mids", "mid_1", nil)
		assertFilteredIDs(t, m, "outers", "outer_1", []string{e.ID})
		assertFilteredIDs(t, m, "roots", "root_1", []string{e.ID})

		if _, err = m.Update(e.ID, func(cur *tagDeepEmbeddedEntry) error {
			cur.TagEmbeddedDeepMidMeta = &TagEmbeddedDeepMidMeta{
				TagEmbeddedDeepInnerMeta: TagEmbeddedDeepInnerMeta{LeafID: "leaf_2"},
				MidID:                    "mid_2",
			}
			return nil
		}); err != nil {
			t.Fatalf("Update(restore intermediate) failed: %v", err)
		}

		assertFilteredIDs(t, m, "leaves", "leaf_2", []string{e.ID})
		assertFilteredIDs(t, m, "mids", "mid_2", []string{e.ID})
		assertFilteredIDs(t, m, "outers", "outer_1", []string{e.ID})
		assertFilteredIDs(t, m, "roots", "root_1", []string{e.ID})

		if _, err = m.Delete(e.ID); err != nil {
			t.Fatalf("Delete() failed: %v", err)
		}

		assertFilteredIDs(t, m, "leaves", "leaf_2", nil)
		assertFilteredIDs(t, m, "mids", "mid_2", nil)
		assertFilteredIDs(t, m, "outers", "outer_1", nil)
		assertFilteredIDs(t, m, "roots", "root_1", nil)
	})
}
