package mojura

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/mojura/backend"
	"github.com/mojura/mojura/filters"
)

type tagCustomID string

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

	if _, _, err = m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "user_2"))); !errors.Is(err, ErrRelationshipNotFound) {
		t.Fatalf("GetFilteredIDs(users) before Reindex error = %v, want ErrRelationshipNotFound", err)
	}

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
