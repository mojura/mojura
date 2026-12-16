package mojura

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sort"
	"sync"
	"testing"

	"github.com/mojura/backend"
	"github.com/mojura/mojura/filters"
)

type unsupportedFilter struct{}

func newCursorsTestDB(t *testing.T) (m *Mojura[*testStruct]) {
	t.Helper()
	var (
		dir  = t.TempDir()
		opts = MakeOpts("cursors_test", dir)
		err  error
	)

	if m, err = New[*testStruct](opts, "users", "contacts", "groups", "tags"); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	return m
}

func newCursorsMemTestDB(t *testing.T) (m *Mojura[*testStruct]) {
	t.Helper()
	var (
		dir  = t.TempDir()
		opts = MakeOpts("cursors_mem_test", dir)
		err  error
	)

	opts.Initializer = newMemBackendInitializer()
	if m, err = New[*testStruct](opts, "users", "contacts", "groups", "tags"); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	return m
}

func seedCursorsTestEntries(t *testing.T, m *Mojura[*testStruct], entries []testStruct) (ids []string) {
	t.Helper()
	ids = make([]string, 0, len(entries))
	err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		for i := range entries {
			var created *testStruct
			entry := entries[i]
			if created, err = txn.New(&entry); err != nil {
				return err
			}

			ids = append(ids, created.ID)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("seed transaction failed: %v", err)
	}

	return ids
}

func seedCursorsTestEntriesWithIDs(t *testing.T, m *Mojura[*testStruct], ids []string, entries []testStruct) {
	t.Helper()
	if len(ids) != len(entries) {
		t.Fatalf("mismatched seed lengths: %d ids vs %d entries", len(ids), len(entries))
	}

	err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		for i := range entries {
			entry := entries[i]
			if _, err = txn.Put(ids[i], &entry); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("seed Put transaction failed: %v", err)
	}
}

func deleteCursorsTestEntries(t *testing.T, m *Mojura[*testStruct], ids ...string) {
	t.Helper()
	err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		for _, id := range ids {
			if _, err = txn.Delete(id); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("delete transaction failed: %v", err)
	}
}

func ensureEmptySubBuckets(t *testing.T, m *Mojura[*testStruct], relationshipKey string, relationshipIDs ...string) {
	t.Helper()
	err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		relBkt, err := txn.getRelationshipBucket([]byte(relationshipKey))
		if err != nil {
			return err
		}

		for _, relationshipID := range relationshipIDs {
			if _, err = relBkt.GetOrCreateBucket([]byte(relationshipID)); err != nil {
				return err
			}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("ensure empty sub-buckets failed: %v", err)
	}
}

func makeCanceledTxn(txn *Transaction[*testStruct]) (out *Transaction[*testStruct], cleanup func()) {
	ctx, cancel := context.WithCancel(context.Background())
	cc := newContextContainer(ctx)
	canceledTxn := *txn
	canceledTxn.cc = cc
	cancel()
	return &canceledTxn, cc.Close
}

func assertFilterCursorCanceled(t *testing.T, name string, fc filterCursor) {
	t.Helper()
	if _, err := fc.First(); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.First() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.Last(); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.Last() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.Next(); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.Next() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.Prev(); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.Prev() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.SeekForward([]byte("user_1"), []byte("00000000")); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.SeekForward() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.SeekReverse([]byte("user_1"), []byte("00000000")); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.SeekReverse() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.HasForward([]byte("00000000")); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.HasForward() err = %v, want context.Canceled", name, err)
	}

	if _, err := fc.HasReverse([]byte("00000000")); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s.HasReverse() err = %v, want context.Canceled", name, err)
	}
}

func assertMultiIDCursorCanceled(t *testing.T, mid *multiIDCursor[*testStruct]) {
	t.Helper()
	if _, err := mid.First(); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.First() err = %v, want context.Canceled", err)
	}

	if _, err := mid.Last(); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.Last() err = %v, want context.Canceled", err)
	}

	if _, err := mid.Next(); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.Next() err = %v, want context.Canceled", err)
	}

	if _, err := mid.Prev(); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.Prev() err = %v, want context.Canceled", err)
	}

	if _, err := mid.Seek("00000000"); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.Seek() err = %v, want context.Canceled", err)
	}

	if _, err := mid.SeekReverse("00000000"); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.SeekReverse() err = %v, want context.Canceled", err)
	}

	if _, err := mid.HasForward("00000000"); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.HasForward() err = %v, want context.Canceled", err)
	}

	if _, err := mid.HasReverse("00000000"); !errors.Is(err, context.Canceled) {
		t.Fatalf("multiIDCursor.HasReverse() err = %v, want context.Canceled", err)
	}
}

func entryIDsFromValues(es []*testStruct) (ids []string) {
	if len(es) == 0 {
		return nil
	}

	ids = make([]string, 0, len(es))
	for _, e := range es {
		ids = append(ids, e.ID)
	}

	return ids
}

func collectCursorIDs(t *testing.T, c Cursor[*testStruct], reverse bool) (ids []string) {
	t.Helper()
	var (
		val *testStruct
		err error
	)

	switch reverse {
	case true:
		val, err = c.Last()
	default:
		val, err = c.First()
	}

	for err == nil {
		ids = append(ids, val.ID)
		switch reverse {
		case true:
			val, err = c.Prev()
		default:
			val, err = c.Next()
		}
	}

	if err != Break {
		t.Fatalf("cursor traversal error = %v, want Break", err)
	}

	return ids
}

func collectIDCursorIDs(t *testing.T, c IDCursor, reverse bool) (ids []string) {
	t.Helper()
	var (
		id  string
		err error
	)

	switch reverse {
	case true:
		id, err = c.Last()
	default:
		id, err = c.First()
	}

	for err == nil {
		ids = append(ids, id)
		switch reverse {
		case true:
			id, err = c.Prev()
		default:
			id, err = c.Next()
		}
	}

	if err != Break {
		t.Fatalf("id cursor traversal error = %v, want Break", err)
	}

	return ids
}

func collectAllPagesValues(t *testing.T, m *Mojura[*testStruct], opts FilteringOpts) (ids []string, pages int) {
	t.Helper()
	for {
		var (
			es     []*testStruct
			lastID string
			err    error
		)

		if es, lastID, err = m.GetFiltered(&opts); err != nil {
			t.Fatalf("GetFiltered() failed: %v", err)
		}

		if len(es) == 0 {
			break
		}

		pages++
		ids = append(ids, entryIDsFromValues(es)...)
		if lastID == "" {
			break
		}

		opts.LastID = lastID
	}

	return ids, pages
}

func collectAllPagesIDs(t *testing.T, m *Mojura[*testStruct], opts FilteringOpts) (ids []string, pages int) {
	t.Helper()
	for {
		var (
			page   []string
			lastID string
			err    error
		)

		if page, lastID, err = m.GetFilteredIDs(&opts); err != nil {
			t.Fatalf("GetFilteredIDs() failed: %v", err)
		}

		if len(page) == 0 {
			break
		}

		pages++
		ids = append(ids, page...)
		if lastID == "" {
			break
		}

		opts.LastID = lastID
	}

	return ids, pages
}

func Test_Unfiltered_LastID_Pagination(t *testing.T) {
	m := newCursorsTestDB(t)
	entries := []testStruct{
		makeTestStruct("user_1", "contact_1", "group_1", "v0"),
		makeTestStruct("user_1", "contact_2", "group_1", "v1"),
		makeTestStruct("user_2", "contact_1", "group_2", "v2"),
		makeTestStruct("user_2", "contact_2", "group_2", "v3"),
		makeTestStruct("user_3", "contact_3", "group_3", "v4"),
	}

	wantForward := seedCursorsTestEntries(t, m, entries)
	wantReverse := []string{"00000004", "00000003", "00000002", "00000001", "00000000"}

	t.Run("forward GetFiltered and GetFilteredIDs pagination", func(t *testing.T) {
		gotVals, valPages := collectAllPagesValues(t, m, FilteringOpts{Limit: 2})
		if valPages != 3 || !reflect.DeepEqual(gotVals, wantForward) {
			t.Fatalf("GetFiltered pages=%d ids=%v, want pages=3 ids=%v", valPages, gotVals, wantForward)
		}

		gotIDs, idPages := collectAllPagesIDs(t, m, FilteringOpts{Limit: 2})
		if idPages != 3 || !reflect.DeepEqual(gotIDs, wantForward) {
			t.Fatalf("GetFilteredIDs pages=%d ids=%v, want pages=3 ids=%v", idPages, gotIDs, wantForward)
		}
	})

	t.Run("reverse GetFiltered and GetFilteredIDs pagination", func(t *testing.T) {
		gotVals, valPages := collectAllPagesValues(t, m, FilteringOpts{Limit: 2, Reverse: true})
		if valPages != 3 || !reflect.DeepEqual(gotVals, wantReverse) {
			t.Fatalf("GetFiltered reverse pages=%d ids=%v, want pages=3 ids=%v", valPages, gotVals, wantReverse)
		}

		gotIDs, idPages := collectAllPagesIDs(t, m, FilteringOpts{Limit: 2, Reverse: true})
		if idPages != 3 || !reflect.DeepEqual(gotIDs, wantReverse) {
			t.Fatalf("GetFilteredIDs reverse pages=%d ids=%v, want pages=3 ids=%v", idPages, gotIDs, wantReverse)
		}
	})

	t.Run("explicit raw and prefixed LastID tokens", func(t *testing.T) {
		type testcase struct {
			name    string
			lastID  string
			reverse bool
			want    []string
		}

		var tests = []testcase{
			{
				name:   "forward prefixed token",
				lastID: "::00000001",
				want:   []string{"00000002", "00000003", "00000004"},
			},
			{
				name:   "forward raw token",
				lastID: "00000001",
				want:   []string{"00000002", "00000003", "00000004"},
			},
			{
				name:    "reverse prefixed token",
				lastID:  "::00000003",
				reverse: true,
				want:    []string{"00000002", "00000001", "00000000"},
			},
			{
				name:    "reverse raw token",
				lastID:  "00000003",
				reverse: true,
				want:    []string{"00000002", "00000001", "00000000"},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				opts := FilteringOpts{Limit: -1, LastID: tt.lastID, Reverse: tt.reverse}
				es, _, err := m.GetFiltered(&opts)
				if err != nil {
					t.Fatalf("GetFiltered() failed: %v", err)
				}

				if got := entryIDsFromValues(es); !reflect.DeepEqual(got, tt.want) {
					t.Fatalf("GetFiltered() = %v, want %v", got, tt.want)
				}

				ids, _, err := m.GetFilteredIDs(&opts)
				if err != nil {
					t.Fatalf("GetFilteredIDs() failed: %v", err)
				}

				if !reflect.DeepEqual(ids, tt.want) {
					t.Fatalf("GetFilteredIDs() = %v, want %v", ids, tt.want)
				}

				var forEachIDs []string
				err = m.ForEachID(func(entryID string) (err error) {
					forEachIDs = append(forEachIDs, entryID)
					return nil
				}, &opts)
				if err != nil {
					t.Fatalf("ForEachID() failed: %v", err)
				}

				if !reflect.DeepEqual(forEachIDs, tt.want) {
					t.Fatalf("ForEachID() = %v, want %v", forEachIDs, tt.want)
				}
			})
		}
	})
}

func Test_baseCursor_And_baseIDCursor_Methods(t *testing.T) {
	m := newCursorsTestDB(t)

	t.Run("empty database", func(t *testing.T) {
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cur, err := txn.Cursor()
			if err != nil {
				return err
			}

			if cur.getCurrentRelationshipID() != "" {
				t.Fatalf("baseCursor.getCurrentRelationshipID() = %q, want empty", cur.getCurrentRelationshipID())
			}

			if _, err = cur.First(); err != Break {
				t.Fatalf("baseCursor.First() err = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("baseCursor.Last() err = %v, want Break", err)
			}

			if _, err = cur.Seek("00000000"); err != Break {
				t.Fatalf("baseCursor.Seek() err = %v, want Break", err)
			}

			if _, err = cur.SeekReverse("::00000000"); err != Break {
				t.Fatalf("baseCursor.SeekReverse() err = %v, want Break", err)
			}

			cur.teardown()

			idCur, err := txn.IDCursor()
			if err != nil {
				return err
			}

			if idCur.getCurrentRelationshipID() != "" {
				t.Fatalf("baseIDCursor.getCurrentRelationshipID() = %q, want empty", idCur.getCurrentRelationshipID())
			}

			if _, err = idCur.First(); err != Break {
				t.Fatalf("baseIDCursor.First() err = %v, want Break", err)
			}

			if _, err = idCur.Last(); err != Break {
				t.Fatalf("baseIDCursor.Last() err = %v, want Break", err)
			}

			if _, err = idCur.Seek("00000000"); err != Break {
				t.Fatalf("baseIDCursor.Seek() err = %v, want Break", err)
			}

			if _, err = idCur.SeekReverse("::00000000"); err != Break {
				t.Fatalf("baseIDCursor.SeekReverse() err = %v, want Break", err)
			}

			idCur.teardown()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	entries := []testStruct{
		makeTestStruct("user_1", "c1", "g1", "a"),
		makeTestStruct("user_1", "c1", "g1", "b"),
		makeTestStruct("user_2", "c2", "g2", "c"),
		makeTestStruct("user_2", "c2", "g2", "d"),
	}
	wantForward := seedCursorsTestEntries(t, m, entries)
	wantReverse := []string{"00000003", "00000002", "00000001", "00000000"}

	err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		cur, err := txn.Cursor()
		if err != nil {
			return err
		}

		if got := collectCursorIDs(t, cur, false); !reflect.DeepEqual(got, wantForward) {
			t.Fatalf("baseCursor forward = %v, want %v", got, wantForward)
		}

		if got := collectCursorIDs(t, cur, true); !reflect.DeepEqual(got, wantReverse) {
			t.Fatalf("baseCursor reverse = %v, want %v", got, wantReverse)
		}

		for _, seekToken := range []string{"00000002", "::00000002"} {
			var val *testStruct
			if val, err = cur.Seek(seekToken); err != nil || val.ID != "00000002" {
				t.Fatalf("baseCursor.Seek(%q) = (%v, %v), want 00000002", seekToken, val, err)
			}

			if val, err = cur.Next(); err != nil || val.ID != "00000003" {
				t.Fatalf("baseCursor.Next() after Seek(%q) = (%v, %v), want 00000003", seekToken, val, err)
			}

			if val, err = cur.SeekReverse(seekToken); err != nil || val.ID != "00000002" {
				t.Fatalf("baseCursor.SeekReverse(%q) = (%v, %v), want 00000002", seekToken, val, err)
			}

			if val, err = cur.Prev(); err != nil || val.ID != "00000001" {
				t.Fatalf("baseCursor.Prev() after SeekReverse(%q) = (%v, %v), want 00000001", seekToken, val, err)
			}
		}

		idCur, err := txn.IDCursor()
		if err != nil {
			return err
		}

		if got := collectIDCursorIDs(t, idCur, false); !reflect.DeepEqual(got, wantForward) {
			t.Fatalf("baseIDCursor forward = %v, want %v", got, wantForward)
		}

		if got := collectIDCursorIDs(t, idCur, true); !reflect.DeepEqual(got, wantReverse) {
			t.Fatalf("baseIDCursor reverse = %v, want %v", got, wantReverse)
		}

		for _, seekToken := range []string{"00000002", "::00000002"} {
			var id string
			if id, err = idCur.Seek(seekToken); err != nil || id != "00000002" {
				t.Fatalf("baseIDCursor.Seek(%q) = (%q, %v), want 00000002", seekToken, id, err)
			}

			if id, err = idCur.Next(); err != nil || id != "00000003" {
				t.Fatalf("baseIDCursor.Next() after Seek(%q) = (%q, %v), want 00000003", seekToken, id, err)
			}

			if id, err = idCur.SeekReverse(seekToken); err != nil || id != "00000002" {
				t.Fatalf("baseIDCursor.SeekReverse(%q) = (%q, %v), want 00000002", seekToken, id, err)
			}

			if id, err = idCur.Prev(); err != nil || id != "00000001" {
				t.Fatalf("baseIDCursor.Prev() after SeekReverse(%q) = (%q, %v), want 00000001", seekToken, id, err)
			}

			var idBytes []byte
			if idBytes, err = idCur.seekReverse([]byte(seekToken)); err != nil || string(idBytes) != "00000002" {
				t.Fatalf("baseIDCursor.seekReverse(%q) = (%q, %v), want 00000002", seekToken, string(idBytes), err)
			}
		}

		return nil
	})
	if err != nil {
		t.Fatalf("ReadTransaction() failed: %v", err)
	}

	t.Run("canceled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cc := newContextContainer(ctx)
			defer cc.Close()

			canceledTxn := *txn
			canceledTxn.cc = cc

			cur, err := txn.Cursor()
			if err != nil {
				return err
			}

			cur.(*baseCursor[*testStruct]).txn = &canceledTxn

			if _, err = cur.First(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseCursor.First() err = %v, want context.Canceled", err)
			}

			if _, err = cur.Last(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseCursor.Last() err = %v, want context.Canceled", err)
			}

			if _, err = cur.Next(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseCursor.Next() err = %v, want context.Canceled", err)
			}

			if _, err = cur.Prev(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseCursor.Prev() err = %v, want context.Canceled", err)
			}

			if _, err = cur.Seek("00000000"); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseCursor.Seek() err = %v, want context.Canceled", err)
			}

			idCur, err := txn.IDCursor()
			if err != nil {
				return err
			}

			idCur.(*baseIDCursor[*testStruct]).txn = &canceledTxn

			if _, err = idCur.First(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseIDCursor.First() err = %v, want context.Canceled", err)
			}

			if _, err = idCur.Last(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseIDCursor.Last() err = %v, want context.Canceled", err)
			}

			if _, err = idCur.Next(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseIDCursor.Next() err = %v, want context.Canceled", err)
			}

			if _, err = idCur.Prev(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseIDCursor.Prev() err = %v, want context.Canceled", err)
			}

			if _, err = idCur.Seek("00000000"); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseIDCursor.Seek() err = %v, want context.Canceled", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() with canceled context failed: %v", err)
		}
	})
}

func Test_FilterCursor_InvalidTypedNilAndNilComparison(t *testing.T) {
	m := newCursorsTestDB(t)
	wantIDs := seedCursorsTestEntries(t, m, []testStruct{
		makeTestStruct("user_1", "c1", "g1", "v0"),
		makeTestStruct("user_2", "c2", "g2", "v1"),
	})

	t.Run("typed-nil and unsupported filters return error without panic", func(t *testing.T) {
		var (
			nilMatch        *filters.MatchFilter
			nilInverseMatch *filters.InverseMatchFilter
			nilComparison   *filters.ComparisonFilter
		)

		type testcase struct {
			name   string
			filter Filter
		}

		var tests = []testcase{
			{name: "typed-nil MatchFilter", filter: nilMatch},
			{name: "typed-nil InverseMatchFilter", filter: nilInverseMatch},
			{name: "typed-nil ComparisonFilter", filter: nilComparison},
			{name: "unsupported filter type", filter: unsupportedFilter{}},
			{name: "untyped nil filter", filter: nil},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				opts := NewFilteringOpts(tt.filter)
				if _, _, err := m.GetFiltered(opts); err == nil {
					t.Fatalf("GetFiltered(%s) succeeded, want error", tt.name)
				}

				if _, _, err := m.GetFilteredIDs(opts); err == nil {
					t.Fatalf("GetFilteredIDs(%s) succeeded, want error", tt.name)
				}

				if _, err := m.GetFirst(opts); err == nil {
					t.Fatalf("GetFirst(%s) succeeded, want error", tt.name)
				}

				if _, err := m.GetLast(opts); err == nil {
					t.Fatalf("GetLast(%s) succeeded, want error", tt.name)
				}

				if err := m.ForEach(func(string, *testStruct) error { return nil }, opts); err == nil {
					t.Fatalf("ForEach(%s) succeeded, want error", tt.name)
				}

				if err := m.ForEachID(func(string) error { return nil }, opts); err == nil {
					t.Fatalf("ForEachID(%s) succeeded, want error", tt.name)
				}
			})
		}
	})

	t.Run("nil ComparisonFn defaults safely", func(t *testing.T) {
		type testcase struct {
			name   string
			filter *filters.ComparisonFilter
		}

		var tests = []testcase{
			{
				name:   "keyed ComparisonFilter with nil Comparison",
				filter: &filters.ComparisonFilter{RelationshipKey: "users"},
			},
			{
				name:   "empty ComparisonFilter with nil Comparison",
				filter: &filters.ComparisonFilter{},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				opts := NewFilteringOpts(tt.filter)
				es, _, err := m.GetFiltered(opts)
				if err != nil {
					t.Fatalf("GetFiltered() failed: %v", err)
				}

				if got := entryIDsFromValues(es); !reflect.DeepEqual(got, wantIDs) {
					t.Fatalf("GetFiltered() = %v, want %v", got, wantIDs)
				}

				first, err := m.GetFirst(opts)
				if err != nil || first.ID != "00000000" {
					t.Fatalf("GetFirst() = (%v, %v), want 00000000", first, err)
				}

				last, err := m.GetLast(opts)
				if err != nil || last.ID != "00000001" {
					t.Fatalf("GetLast() = (%v, %v), want 00000001", last, err)
				}
			})
		}
	})
}

func Test_comparisonCursor_Keyed_RangeBounds(t *testing.T) {
	m := newCursorsTestDB(t)
	seedCursorsTestEntries(t, m, []testStruct{
		makeTestStruct("user_1", "c1", "g1", "v0"), // 00000000
		makeTestStruct("user_1", "c2", "g1", "v1"), // 00000001
		makeTestStruct("user_2", "c1", "g2", "v2"), // 00000002
		makeTestStruct("user_2", "c2", "g2", "v3"), // 00000003
		makeTestStruct("user_3", "c1", "g3", "v4"), // 00000004
		makeTestStruct("user_4", "c1", "g4", "v5"), // 00000005
		makeTestStruct("user_4", "c2", "g4", "v6"), // 00000006
	})

	type testcase struct {
		name        string
		filter      *filters.ComparisonFilter
		wantForward []string
		wantReverse []string
		seekForward string
		seekFwdID   string
		seekReverse string
		seekRevID   string
	}

	var tests = []testcase{
		{
			name:        "Range inside bounds",
			filter:      filters.Range("users", "user_2", "user_3"),
			wantForward: []string{"00000002", "00000003", "00000004"},
			wantReverse: []string{"00000004", "00000003", "00000002"},
			seekForward: "user_2::00000003",
			seekFwdID:   "00000003",
			seekReverse: "user_3::00000004",
			seekRevID:   "00000004",
		},
		{
			name:        "Range single bucket exact bounds",
			filter:      filters.Range("users", "user_2", "user_2"),
			wantForward: []string{"00000002", "00000003"},
			wantReverse: []string{"00000003", "00000002"},
			seekForward: "user_2::00000002",
			seekFwdID:   "00000002",
			seekReverse: "user_2::00000003",
			seekRevID:   "00000003",
		},
		{
			name:        "Range exact all bounds",
			filter:      filters.Range("users", "user_1", "user_4"),
			wantForward: []string{"00000000", "00000001", "00000002", "00000003", "00000004", "00000005", "00000006"},
			wantReverse: []string{"00000006", "00000005", "00000004", "00000003", "00000002", "00000001", "00000000"},
			seekForward: "user_3::00000004",
			seekFwdID:   "00000004",
			seekReverse: "user_2::00000002",
			seekRevID:   "00000002",
		},
		{
			name:        "Range end exceeding all keys",
			filter:      filters.Range("users", "user_3", "user_9"),
			wantForward: []string{"00000004", "00000005", "00000006"},
			wantReverse: []string{"00000006", "00000005", "00000004"},
			seekForward: "user_3::00000004",
			seekFwdID:   "00000004",
			seekReverse: "user_9::00000000",
			seekRevID:   "00000006",
		},
		{
			name:        "Range start before all keys",
			filter:      filters.Range("users", "user_0", "user_2"),
			wantForward: []string{"00000000", "00000001", "00000002", "00000003"},
			wantReverse: []string{"00000003", "00000002", "00000001", "00000000"},
			seekForward: "user_0::00000000",
			seekFwdID:   "00000000",
			seekReverse: "user_2::00000002",
			seekRevID:   "00000002",
		},
		{
			name:        "Range disjoint start greater than all",
			filter:      filters.Range("users", "user_8", "user_9"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "Range disjoint end less than all",
			filter:      filters.Range("users", "user_0", "user_05"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name: "ComparisonWithRange skips middle keys",
			filter: filters.ComparisonWithRange("users", "user_1", "user_4", func(id string) (ok bool, err error) {
				return id == "user_1" || id == "user_4", nil
			}),
			wantForward: []string{"00000000", "00000001", "00000005", "00000006"},
			wantReverse: []string{"00000006", "00000005", "00000001", "00000000"},
			seekForward: "user_2::00000002",
			seekFwdID:   "00000005",
			seekReverse: "user_3::00000004",
			seekRevID:   "00000001",
		},
		{
			name:        "LessThan middle",
			filter:      filters.LessThan("users", "user_3"),
			wantForward: []string{"00000000", "00000001", "00000002", "00000003"},
			wantReverse: []string{"00000003", "00000002", "00000001", "00000000"},
		},
		{
			name:        "LessThan first key empty",
			filter:      filters.LessThan("users", "user_1"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "LessThanOrEqualTo middle",
			filter:      filters.LessThanOrEqualTo("users", "user_2"),
			wantForward: []string{"00000000", "00000001", "00000002", "00000003"},
			wantReverse: []string{"00000003", "00000002", "00000001", "00000000"},
		},
		{
			name:        "LessThanOrEqualTo before all empty",
			filter:      filters.LessThanOrEqualTo("users", "user_0"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "GreaterThan middle",
			filter:      filters.GreaterThan("users", "user_2"),
			wantForward: []string{"00000004", "00000005", "00000006"},
			wantReverse: []string{"00000006", "00000005", "00000004"},
		},
		{
			name:        "GreaterThan last key empty",
			filter:      filters.GreaterThan("users", "user_4"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "GreaterThanOrEqualTo middle",
			filter:      filters.GreaterThanOrEqualTo("users", "user_3"),
			wantForward: []string{"00000004", "00000005", "00000006"},
			wantReverse: []string{"00000006", "00000005", "00000004"},
		},
		{
			name:        "GreaterThanOrEqualTo after all empty",
			filter:      filters.GreaterThanOrEqualTo("users", "user_9"),
			wantForward: nil,
			wantReverse: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := NewFilteringOpts(tt.filter)
			es, _, err := m.GetFiltered(opts)
			if err != nil {
				t.Fatalf("GetFiltered(forward) failed: %v", err)
			}

			if got := entryIDsFromValues(es); !reflect.DeepEqual(got, tt.wantForward) {
				t.Fatalf("GetFiltered(forward) = %v, want %v", got, tt.wantForward)
			}

			revOpts := FilteringOpts{Filters: []Filter{tt.filter}, Reverse: true, Limit: -1}
			revEs, _, err := m.GetFiltered(&revOpts)
			if err != nil {
				t.Fatalf("GetFiltered(reverse) failed: %v", err)
			}

			if got := entryIDsFromValues(revEs); !reflect.DeepEqual(got, tt.wantReverse) {
				t.Fatalf("GetFiltered(reverse) = %v, want %v", got, tt.wantReverse)
			}

			if len(tt.wantForward) > 0 {
				pagedFwd, _ := collectAllPagesValues(t, m, FilteringOpts{Filters: []Filter{tt.filter}, Limit: 2})
				if !reflect.DeepEqual(pagedFwd, tt.wantForward) {
					t.Fatalf("paginated forward = %v, want %v", pagedFwd, tt.wantForward)
				}

				pagedRev, _ := collectAllPagesValues(t, m, FilteringOpts{Filters: []Filter{tt.filter}, Limit: 2, Reverse: true})
				if !reflect.DeepEqual(pagedRev, tt.wantReverse) {
					t.Fatalf("paginated reverse = %v, want %v", pagedRev, tt.wantReverse)
				}
			}

			firstVal, firstErr := m.GetFirst(opts)
			lastVal, lastErr := m.GetLast(opts)
			switch len(tt.wantForward) {
			case 0:
				if !errors.Is(firstErr, ErrEntryNotFound) {
					t.Fatalf("GetFirst() err = %v, want ErrEntryNotFound", firstErr)
				}

				if !errors.Is(lastErr, ErrEntryNotFound) {
					t.Fatalf("GetLast() err = %v, want ErrEntryNotFound", lastErr)
				}
			default:
				if firstErr != nil || firstVal.ID != tt.wantForward[0] {
					t.Fatalf("GetFirst() = (%v, %v), want %s", firstVal, firstErr, tt.wantForward[0])
				}

				if lastErr != nil || lastVal.ID != tt.wantReverse[0] {
					t.Fatalf("GetLast() = (%v, %v), want %s", lastVal, lastErr, tt.wantReverse[0])
				}
			}

			var forEachIDs []string
			err = m.ForEach(func(id string, _ *testStruct) error {
				forEachIDs = append(forEachIDs, id)
				return nil
			}, opts)
			if err != nil {
				t.Fatalf("ForEach(forward) failed: %v", err)
			}

			if !reflect.DeepEqual(forEachIDs, tt.wantForward) {
				t.Fatalf("ForEach(forward) = %v, want %v", forEachIDs, tt.wantForward)
			}

			err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				cur, err := txn.Cursor(tt.filter)
				if err != nil {
					return err
				}

				if got := collectCursorIDs(t, cur, false); !reflect.DeepEqual(got, tt.wantForward) {
					t.Fatalf("Cursor forward = %v, want %v", got, tt.wantForward)
				}

				if got := collectCursorIDs(t, cur, true); !reflect.DeepEqual(got, tt.wantReverse) {
					t.Fatalf("Cursor reverse = %v, want %v", got, tt.wantReverse)
				}

				if tt.seekForward != "" {
					var val *testStruct
					if val, err = cur.Seek(tt.seekForward); err != nil || val.ID != tt.seekFwdID {
						t.Fatalf("Cursor.Seek(%q) = (%v, %v), want %s", tt.seekForward, val, err, tt.seekFwdID)
					}
				}

				if tt.seekReverse != "" {
					var val *testStruct
					if val, err = cur.SeekReverse(tt.seekReverse); err != nil || val.ID != tt.seekRevID {
						t.Fatalf("Cursor.SeekReverse(%q) = (%v, %v), want %s", tt.seekReverse, val, err, tt.seekRevID)
					}
				}

				fc, err := newKeyComparisonCursor(txn, tt.filter)
				if err != nil {
					return err
				}

				if len(tt.wantForward) > 0 {
					target := []byte(tt.wantForward[len(tt.wantForward)-1])
					if ok, err := fc.HasForward(target); err != nil || !ok {
						t.Fatalf("HasForward(%s) = (%v, %v), want (true, nil)", target, ok, err)
					}

					if ok, err := fc.HasReverse([]byte(tt.wantForward[0])); err != nil || !ok {
						t.Fatalf("HasReverse(%s) = (%v, %v), want (true, nil)", tt.wantForward[0], ok, err)
					}
				}

				if ok, err := fc.HasForward([]byte("99999999")); err != nil || ok {
					t.Fatalf("HasForward(99999999) = (%v, %v), want (false, nil)", ok, err)
				}

				if ok, err := fc.HasReverse([]byte("99999999")); err != nil || ok {
					t.Fatalf("HasReverse(99999999) = (%v, %v), want (false, nil)", ok, err)
				}

				return nil
			})
			if err != nil {
				t.Fatalf("ReadTransaction() failed: %v", err)
			}
		})
	}

	t.Run("SeekForward and SeekReverse with empty relationshipID and out-of-range targets", func(t *testing.T) {
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			bounded, err := newKeyComparisonCursor(txn, filters.Range("users", "user_2", "user_3"))
			if err != nil {
				return err
			}

			// Empty relationshipID ("::00000002") must not panic.
			id, err := bounded.SeekForward(nil, []byte("00000002"))
			if err != nil || string(id) != "00000002" {
				t.Fatalf("bounded SeekForward(nil, 00000002) = (%q, %v), want 00000002", string(id), err)
			}

			if _, err = bounded.SeekReverse(nil, []byte("00000002")); err != Break {
				t.Fatalf("bounded SeekReverse(nil, 00000002) err = %v, want Break", err)
			}

			if _, err = bounded.SeekForward([]byte("user_9"), []byte("00000000")); err != Break {
				t.Fatalf("bounded SeekForward(user_9) err = %v, want Break", err)
			}

			if _, err = bounded.SeekReverse([]byte("user_0"), []byte("00000000")); err != Break {
				t.Fatalf("bounded SeekReverse(user_0) err = %v, want Break", err)
			}

			if _, err = bounded.SeekForward([]byte("user_3"), []byte("99999999")); err != Break {
				t.Fatalf("bounded SeekForward(user_3, 99999999) err = %v, want Break", err)
			}

			id, err = bounded.SeekReverse([]byte("user_3"), []byte("99999999"))
			if err != nil || string(id) != "00000004" {
				t.Fatalf("bounded SeekReverse(user_3, 99999999) = (%q, %v), want 00000004", string(id), err)
			}

			unbounded, err := newKeyComparisonCursor(txn, filters.Comparison("users", nil))
			if err != nil {
				return err
			}

			id, err = unbounded.SeekForward(nil, []byte("00000001"))
			if err != nil || string(id) != "00000001" {
				t.Fatalf("unbounded SeekForward(nil, 00000001) = (%q, %v), want 00000001", string(id), err)
			}

			id, err = unbounded.SeekReverse(nil, []byte("00000001"))
			if err != nil || string(id) != "00000001" {
				t.Fatalf("unbounded SeekReverse(nil, 00000001) = (%q, %v), want 00000001", string(id), err)
			}

			// Multi-cursor seek with "::id" token.
			cur, err := txn.Cursor(filters.Range("users", "user_2", "user_3"))
			if err != nil {
				return err
			}

			val, err := cur.Seek("::00000002")
			if err != nil || val.ID != "00000002" {
				t.Fatalf("Cursor.Seek(::00000002) = (%v, %v), want 00000002", val, err)
			}

			if _, err = cur.SeekReverse("::00000002"); err != Break {
				t.Fatalf("Cursor.SeekReverse(::00000002) err = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("ComparisonFn error propagation", func(t *testing.T) {
		wantErr := errors.New("boom")
		errFilter := filters.Comparison("users", func(string) (bool, error) {
			return false, wantErr
		})

		opts := NewFilteringOpts(errFilter)
		if _, _, err := m.GetFiltered(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetFiltered() err = %v, want %v", err, wantErr)
		}

		if _, err := m.GetFirst(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetFirst() err = %v, want %v", err, wantErr)
		}

		if _, err := m.GetLast(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetLast() err = %v, want %v", err, wantErr)
		}

		if err := m.ForEach(func(string, *testStruct) error { return nil }, opts); !errors.Is(err, wantErr) {
			t.Fatalf("ForEach() err = %v, want %v", err, wantErr)
		}

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cur, err := txn.Cursor(errFilter)
			if err != nil {
				return err
			}

			if _, err = cur.First(); !errors.Is(err, wantErr) {
				t.Fatalf("Cursor.First() err = %v, want %v", err, wantErr)
			}

			if _, err = cur.Last(); !errors.Is(err, wantErr) {
				t.Fatalf("Cursor.Last() err = %v, want %v", err, wantErr)
			}

			if _, err = cur.Seek("user_1::00000000"); !errors.Is(err, wantErr) {
				t.Fatalf("Cursor.Seek() err = %v, want %v", err, wantErr)
			}

			if _, err = cur.SeekReverse("user_1::00000000"); !errors.Is(err, wantErr) {
				t.Fatalf("Cursor.SeekReverse() err = %v, want %v", err, wantErr)
			}

			fc, err := newKeyComparisonCursor(txn, errFilter)
			if err != nil {
				return err
			}

			if _, err = fc.HasForward([]byte("00000000")); !errors.Is(err, wantErr) {
				t.Fatalf("HasForward() err = %v, want %v", err, wantErr)
			}

			if _, err = fc.HasReverse([]byte("00000000")); !errors.Is(err, wantErr) {
				t.Fatalf("HasReverse() err = %v, want %v", err, wantErr)
			}

			fc.teardown()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("missing relationshipKey returns ErrRelationshipNotFound", func(t *testing.T) {
		opts := NewFilteringOpts(filters.Comparison("does_not_exist", nil))
		if _, _, err := m.GetFiltered(opts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("GetFiltered() err = %v, want ErrRelationshipNotFound", err)
		}

		if _, err := m.GetFirst(opts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("GetFirst() err = %v, want ErrRelationshipNotFound", err)
		}
	})

	t.Run("empty relationship bucket and done context", func(t *testing.T) {
		emptyDB := newCursorsTestDB(t)
		err := emptyDB.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newKeyComparisonCursor(txn, filters.Range("users", "user_1", "user_2"))
			if err != nil {
				return err
			}

			if _, err = fc.First(); err != Break {
				t.Fatalf("empty First() err = %v, want Break", err)
			}

			if _, err = fc.Last(); err != Break {
				t.Fatalf("empty Last() err = %v, want Break", err)
			}

			if _, err = fc.Next(); err != Break {
				t.Fatalf("empty Next() err = %v, want Break", err)
			}

			if _, err = fc.Prev(); err != Break {
				t.Fatalf("empty Prev() err = %v, want Break", err)
			}

			if _, err = fc.SeekForward([]byte("user_1"), []byte("00000000")); err != Break {
				t.Fatalf("empty SeekForward() err = %v, want Break", err)
			}

			if _, err = fc.SeekReverse([]byte("user_1"), []byte("00000000")); err != Break {
				t.Fatalf("empty SeekReverse() err = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(emptyDB) failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newKeyComparisonCursor(txn, filters.Comparison("users", nil))
			if err != nil {
				return err
			}

			cc := newContextContainer(ctx)
			defer cc.Close()

			canceledTxn := *txn
			canceledTxn.cc = cc
			fc.txn = &canceledTxn

			cancel()

			if _, err = fc.First(); !errors.Is(err, context.Canceled) {
				t.Fatalf("First() err = %v, want context.Canceled", err)
			}

			if _, err = fc.Last(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Last() err = %v, want context.Canceled", err)
			}

			if _, err = fc.Next(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Next() err = %v, want context.Canceled", err)
			}

			if _, err = fc.Prev(); !errors.Is(err, context.Canceled) {
				t.Fatalf("Prev() err = %v, want context.Canceled", err)
			}

			if _, err = fc.SeekForward([]byte("user_1"), []byte("00000000")); !errors.Is(err, context.Canceled) {
				t.Fatalf("SeekForward() err = %v, want context.Canceled", err)
			}

			if _, err = fc.SeekReverse([]byte("user_1"), []byte("00000000")); !errors.Is(err, context.Canceled) {
				t.Fatalf("SeekReverse() err = %v, want context.Canceled", err)
			}

			if _, err = fc.HasForward([]byte("00000000")); !errors.Is(err, context.Canceled) {
				t.Fatalf("HasForward() err = %v, want context.Canceled", err)
			}

			if _, err = fc.HasReverse([]byte("00000000")); !errors.Is(err, context.Canceled) {
				t.Fatalf("HasReverse() err = %v, want context.Canceled", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(canceled) failed: %v", err)
		}
	})

	t.Run("empty sub-buckets skipped by First, Last, SeekForward, and SeekReverse", func(t *testing.T) {
		emptySubDB := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, emptySubDB,
			[]string{"00000000", "00000001", "00000002", "00000003", "00000004", "00000005"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v0"),
				makeTestStruct("user_2", "c1", "g1", "v1"),
				makeTestStruct("user_3", "c1", "g1", "v2"),
				makeTestStruct("user_3", "c1", "g1", "v3"),
				makeTestStruct("user_4", "c1", "g1", "v4"),
				makeTestStruct("user_5", "c1", "g1", "v5"),
			},
		)
		deleteCursorsTestEntries(t, emptySubDB, "00000000", "00000001", "00000004", "00000005")
		ensureEmptySubBuckets(t, emptySubDB, "users", "user_1", "user_2", "user_4", "user_5")

		if first, err := emptySubDB.GetFirst(NewFilteringOpts(filters.Comparison("users", nil))); err != nil || first.ID != "00000002" {
			t.Fatalf("GetFirst() = (%v, %v), want 00000002", first, err)
		}

		if last, err := emptySubDB.GetLast(NewFilteringOpts(filters.Comparison("users", nil))); err != nil || last.ID != "00000003" {
			t.Fatalf("GetLast() = (%v, %v), want 00000003", last, err)
		}

		err := emptySubDB.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newKeyComparisonCursor(txn, filters.Comparison("users", nil))
			if err != nil {
				return err
			}
			defer fc.teardown()

			if id, err := fc.First(); err != nil || string(id) != "00000002" {
				t.Fatalf("First() = (%q, %v), want 00000002", string(id), err)
			}

			if id, err := fc.Last(); err != nil || string(id) != "00000003" {
				t.Fatalf("Last() = (%q, %v), want 00000003", string(id), err)
			}

			if id, err := fc.SeekForward([]byte("user_1"), []byte("00000000")); err != nil || string(id) != "00000002" {
				t.Fatalf("SeekForward(user_1) = (%q, %v), want 00000002", string(id), err)
			}

			if id, err := fc.SeekReverse([]byte("user_5"), []byte("99999999")); err != nil || string(id) != "00000003" {
				t.Fatalf("SeekReverse(user_5) = (%q, %v), want 00000003", string(id), err)
			}

			bounded, err := newKeyComparisonCursor(txn, filters.Range("users", "user_1", "user_4"))
			if err != nil {
				return err
			}
			defer bounded.teardown()

			if id, err := bounded.First(); err != nil || string(id) != "00000002" {
				t.Fatalf("bounded.First() = (%q, %v), want 00000002", string(id), err)
			}

			if id, err := bounded.Last(); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.Last() = (%q, %v), want 00000003", string(id), err)
			}

			if id, err := bounded.SeekReverse([]byte("user_4"), []byte("99999999")); err != nil || string(id) != "00000003" {
				t.Fatalf("bounded.SeekReverse(user_4) = (%q, %v), want 00000003", string(id), err)
			}

			emptyLow, err := newKeyComparisonCursor(txn, filters.Range("users", "user_1", "user_2"))
			if err != nil {
				return err
			}
			defer emptyLow.teardown()

			if _, err := emptyLow.First(); err != Break {
				t.Fatalf("emptyLow.First() err = %v, want Break", err)
			}

			emptyHigh, err := newKeyComparisonCursor(txn, filters.Range("users", "user_4", "user_5"))
			if err != nil {
				return err
			}
			defer emptyHigh.teardown()

			if _, err := emptyHigh.Last(); err != Break {
				t.Fatalf("emptyHigh.Last() err = %v, want Break", err)
			}

			if _, err := emptyHigh.SeekReverse([]byte("user_4"), []byte("00000000")); err != Break {
				t.Fatalf("emptyHigh.SeekReverse(user_4) err = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(emptySubDB) failed: %v", err)
		}
	})
}

func Test_baseComparisonCursor_RangeBounds(t *testing.T) {
	m := newCursorsTestDB(t)
	seedCursorsTestEntriesWithIDs(t, m,
		[]string{"00000001", "00000002", "00000003", "00000004", "00000005"},
		[]testStruct{
			makeTestStruct("user_1", "c1", "g1", "v1"),
			makeTestStruct("user_2", "c1", "g1", "v2"),
			makeTestStruct("user_3", "c1", "g1", "v3"),
			makeTestStruct("user_4", "c1", "g1", "v4"),
			makeTestStruct("user_5", "c1", "g1", "v5"),
		},
	)

	type testcase struct {
		name        string
		filter      *filters.ComparisonFilter
		wantForward []string
		wantReverse []string
		seekForward string
		seekFwdID   string
		seekReverse string
		seekRevID   string
	}

	var tests = []testcase{
		{
			name:        "Range inside bounds",
			filter:      filters.Range("", "00000002", "00000004"),
			wantForward: []string{"00000002", "00000003", "00000004"},
			wantReverse: []string{"00000004", "00000003", "00000002"},
			seekForward: "::00000000",
			seekFwdID:   "00000002",
			seekReverse: "::00000009",
			seekRevID:   "00000004",
		},
		{
			name:        "Range exact bounds",
			filter:      filters.Range("", "00000001", "00000005"),
			wantForward: []string{"00000001", "00000002", "00000003", "00000004", "00000005"},
			wantReverse: []string{"00000005", "00000004", "00000003", "00000002", "00000001"},
			seekForward: "::00000003",
			seekFwdID:   "00000003",
			seekReverse: "::00000003",
			seekRevID:   "00000003",
		},
		{
			name:        "Range single exact item",
			filter:      filters.Range("", "00000003", "00000003"),
			wantForward: []string{"00000003"},
			wantReverse: []string{"00000003"},
		},
		{
			name:        "Range end exceeding all",
			filter:      filters.Range("", "00000004", "00000099"),
			wantForward: []string{"00000004", "00000005"},
			wantReverse: []string{"00000005", "00000004"},
		},
		{
			name:        "Range start before all",
			filter:      filters.Range("", "00000000", "00000002"),
			wantForward: []string{"00000001", "00000002"},
			wantReverse: []string{"00000002", "00000001"},
		},
		{
			name:        "Range disjoint start after all",
			filter:      filters.Range("", "00000008", "00000009"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "Range disjoint end before all",
			filter:      filters.Range("", "00000000", "00000000"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name: "ComparisonWithRange odd IDs",
			filter: filters.ComparisonWithRange("", "00000001", "00000005", func(id string) (ok bool, err error) {
				return id == "00000001" || id == "00000003" || id == "00000005", nil
			}),
			wantForward: []string{"00000001", "00000003", "00000005"},
			wantReverse: []string{"00000005", "00000003", "00000001"},
			seekForward: "::00000002",
			seekFwdID:   "00000003",
			seekReverse: "::00000004",
			seekRevID:   "00000003",
		},
		{
			name:        "LessThan middle",
			filter:      filters.LessThan("", "00000003"),
			wantForward: []string{"00000001", "00000002"},
			wantReverse: []string{"00000002", "00000001"},
		},
		{
			name:        "LessThan first empty",
			filter:      filters.LessThan("", "00000001"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "LessThanOrEqualTo middle",
			filter:      filters.LessThanOrEqualTo("", "00000003"),
			wantForward: []string{"00000001", "00000002", "00000003"},
			wantReverse: []string{"00000003", "00000002", "00000001"},
		},
		{
			name:        "LessThanOrEqualTo before all empty",
			filter:      filters.LessThanOrEqualTo("", "00000000"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "GreaterThan middle",
			filter:      filters.GreaterThan("", "00000003"),
			wantForward: []string{"00000004", "00000005"},
			wantReverse: []string{"00000005", "00000004"},
		},
		{
			name:        "GreaterThan last empty",
			filter:      filters.GreaterThan("", "00000005"),
			wantForward: nil,
			wantReverse: nil,
		},
		{
			name:        "GreaterThanOrEqualTo middle",
			filter:      filters.GreaterThanOrEqualTo("", "00000003"),
			wantForward: []string{"00000003", "00000004", "00000005"},
			wantReverse: []string{"00000005", "00000004", "00000003"},
		},
		{
			name:        "GreaterThanOrEqualTo after all empty",
			filter:      filters.GreaterThanOrEqualTo("", "00000009"),
			wantForward: nil,
			wantReverse: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := NewFilteringOpts(tt.filter)
			es, _, err := m.GetFiltered(opts)
			if err != nil {
				t.Fatalf("GetFiltered(forward) failed: %v", err)
			}

			if got := entryIDsFromValues(es); !reflect.DeepEqual(got, tt.wantForward) {
				t.Fatalf("GetFiltered(forward) = %v, want %v", got, tt.wantForward)
			}

			revOpts := FilteringOpts{Filters: []Filter{tt.filter}, Reverse: true, Limit: -1}
			revEs, _, err := m.GetFiltered(&revOpts)
			if err != nil {
				t.Fatalf("GetFiltered(reverse) failed: %v", err)
			}

			if got := entryIDsFromValues(revEs); !reflect.DeepEqual(got, tt.wantReverse) {
				t.Fatalf("GetFiltered(reverse) = %v, want %v", got, tt.wantReverse)
			}

			if len(tt.wantForward) > 0 {
				pagedFwd, _ := collectAllPagesValues(t, m, FilteringOpts{Filters: []Filter{tt.filter}, Limit: 1})
				if !reflect.DeepEqual(pagedFwd, tt.wantForward) {
					t.Fatalf("paginated forward = %v, want %v", pagedFwd, tt.wantForward)
				}

				pagedRev, _ := collectAllPagesValues(t, m, FilteringOpts{Filters: []Filter{tt.filter}, Limit: 1, Reverse: true})
				if !reflect.DeepEqual(pagedRev, tt.wantReverse) {
					t.Fatalf("paginated reverse = %v, want %v", pagedRev, tt.wantReverse)
				}
			}

			firstVal, firstErr := m.GetFirst(opts)
			lastVal, lastErr := m.GetLast(opts)
			switch len(tt.wantForward) {
			case 0:
				if !errors.Is(firstErr, ErrEntryNotFound) {
					t.Fatalf("GetFirst() err = %v, want ErrEntryNotFound", firstErr)
				}

				if !errors.Is(lastErr, ErrEntryNotFound) {
					t.Fatalf("GetLast() err = %v, want ErrEntryNotFound", lastErr)
				}
			default:
				if firstErr != nil || firstVal.ID != tt.wantForward[0] {
					t.Fatalf("GetFirst() = (%v, %v), want %s", firstVal, firstErr, tt.wantForward[0])
				}

				if lastErr != nil || lastVal.ID != tt.wantReverse[0] {
					t.Fatalf("GetLast() = (%v, %v), want %s", lastVal, lastErr, tt.wantReverse[0])
				}
			}

			err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				cur, err := txn.Cursor(tt.filter)
				if err != nil {
					return err
				}

				if got := collectCursorIDs(t, cur, false); !reflect.DeepEqual(got, tt.wantForward) {
					t.Fatalf("Cursor forward = %v, want %v", got, tt.wantForward)
				}

				if got := collectCursorIDs(t, cur, true); !reflect.DeepEqual(got, tt.wantReverse) {
					t.Fatalf("Cursor reverse = %v, want %v", got, tt.wantReverse)
				}

				if tt.seekForward != "" {
					var val *testStruct
					if val, err = cur.Seek(tt.seekForward); err != nil || val.ID != tt.seekFwdID {
						t.Fatalf("Cursor.Seek(%q) = (%v, %v), want %s", tt.seekForward, val, err, tt.seekFwdID)
					}
				}

				if tt.seekReverse != "" {
					var val *testStruct
					if val, err = cur.SeekReverse(tt.seekReverse); err != nil || val.ID != tt.seekRevID {
						t.Fatalf("Cursor.SeekReverse(%q) = (%v, %v), want %s", tt.seekReverse, val, err, tt.seekRevID)
					}
				}

				fc, err := newBaseComparisonCursor(txn, tt.filter)
				if err != nil {
					return err
				}

				if fc.getCurrentRelationshipID() != "" {
					t.Fatalf("getCurrentRelationshipID() = %q, want empty", fc.getCurrentRelationshipID())
				}

				if len(tt.wantForward) > 0 {
					if ok, err := fc.HasForward([]byte(tt.wantForward[0])); err != nil || !ok {
						t.Fatalf("HasForward(%s) = (%v, %v), want true", tt.wantForward[0], ok, err)
					}

					if ok, err := fc.HasReverse([]byte(tt.wantReverse[0])); err != nil || !ok {
						t.Fatalf("HasReverse(%s) = (%v, %v), want true", tt.wantReverse[0], ok, err)
					}
				}

				if ok, err := fc.HasForward([]byte("99999999")); err != nil || ok {
					t.Fatalf("HasForward(99999999) = (%v, %v), want false", ok, err)
				}

				if ok, err := fc.HasReverse([]byte("99999999")); err != nil || ok {
					t.Fatalf("HasReverse(99999999) = (%v, %v), want false", ok, err)
				}

				fc.teardown()
				return nil
			})
			if err != nil {
				t.Fatalf("ReadTransaction() failed: %v", err)
			}
		})
	}

	t.Run("out-of-range SeekForward and SeekReverse", func(t *testing.T) {
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newBaseComparisonCursor(txn, filters.Range("", "00000002", "00000004"))
			if err != nil {
				return err
			}

			if _, err = fc.SeekForward(nil, []byte("00000009")); err != Break {
				t.Fatalf("SeekForward(00000009) err = %v, want Break", err)
			}

			if _, err = fc.SeekReverse(nil, []byte("00000000")); err != Break {
				t.Fatalf("SeekReverse(00000000) err = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("ComparisonFn error propagation", func(t *testing.T) {
		wantErr := errors.New("base comparison error")
		errFilter := filters.Comparison("", func(string) (bool, error) {
			return false, wantErr
		})

		opts := NewFilteringOpts(errFilter)
		if _, _, err := m.GetFiltered(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetFiltered() err = %v, want %v", err, wantErr)
		}

		if _, err := m.GetFirst(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetFirst() err = %v, want %v", err, wantErr)
		}

		if _, err := m.GetLast(opts); !errors.Is(err, wantErr) {
			t.Fatalf("GetLast() err = %v, want %v", err, wantErr)
		}

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newBaseComparisonCursor(txn, errFilter)
			if err != nil {
				return err
			}

			if _, err = fc.HasForward([]byte("00000001")); !errors.Is(err, wantErr) {
				t.Fatalf("HasForward() err = %v, want %v", err, wantErr)
			}

			if _, err = fc.HasReverse([]byte("00000001")); !errors.Is(err, wantErr) {
				t.Fatalf("HasReverse() err = %v, want %v", err, wantErr)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}

func Test_inverseMatchCursor_EdgeCases(t *testing.T) {
	t.Run("empty relationship bucket", func(t *testing.T) {
		m := newCursorsTestDB(t)
		opts := NewFilteringOpts(filters.InverseMatch("users", "user_0"))

		es, _, err := m.GetFiltered(opts)
		if err != nil || len(es) != 0 {
			t.Fatalf("GetFiltered() = (%v, %v), want empty", es, err)
		}

		if _, err = m.GetFirst(opts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetFirst() err = %v, want ErrEntryNotFound", err)
		}

		if _, err = m.GetLast(opts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetLast() err = %v, want ErrEntryNotFound", err)
		}

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cur, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_0"))
			if err != nil {
				return err
			}

			if _, err = cur.First(); err != Break {
				t.Fatalf("First() err = %v, want Break", err)
			}

			if _, err = cur.Last(); err != Break {
				t.Fatalf("Last() err = %v, want Break", err)
			}

			if _, err = cur.Next(); err != Break {
				t.Fatalf("Next() err = %v, want Break", err)
			}

			if _, err = cur.Prev(); err != Break {
				t.Fatalf("Prev() err = %v, want Break", err)
			}

			if _, err = cur.SeekForward(nil, []byte("00000000")); err != Break {
				t.Fatalf("SeekForward() err = %v, want Break", err)
			}

			if _, err = cur.SeekReverse(nil, []byte("00000000")); err != Break {
				t.Fatalf("SeekReverse() err = %v, want Break", err)
			}

			if ok, err := cur.HasForward([]byte("00000000")); err != nil || !ok {
				t.Fatalf("HasForward() = (%v, %v), want (true, nil)", ok, err)
			}

			if ok, err := cur.HasReverse([]byte("00000000")); err != nil || !ok {
				t.Fatalf("HasReverse() = (%v, %v), want (true, nil)", ok, err)
			}

			cur.teardown()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("single relationship bucket", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_0", "c1", "g1", "v0"),
			makeTestStruct("user_0", "c1", "g1", "v1"),
		})

		opts := NewFilteringOpts(filters.InverseMatch("users", "user_0"))
		es, _, err := m.GetFiltered(opts)
		if err != nil || len(es) != 0 {
			t.Fatalf("GetFiltered() = (%v, %v), want empty", es, err)
		}

		if _, err = m.GetFirst(opts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetFirst() err = %v, want ErrEntryNotFound", err)
		}

		if _, err = m.GetLast(opts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetLast() err = %v, want ErrEntryNotFound", err)
		}
	})

	t.Run("SeekReverse across target into multi-entry preceding bucket and reverse pagination", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_0", "c1", "g1", "v0"), // 00000000
			makeTestStruct("user_0", "c1", "g1", "v1"), // 00000001
			makeTestStruct("user_0", "c1", "g1", "v2"), // 00000002 (LAST of user_0)
			makeTestStruct("user_1", "c1", "g1", "v3"), // 00000003 (excluded target)
			makeTestStruct("user_2", "c1", "g1", "v4"), // 00000004
			makeTestStruct("user_2", "c1", "g1", "v5"), // 00000005
		})

		filter := filters.InverseMatch("users", "user_1")
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cur, err := newInverseMatchCursor(txn, filter)
			if err != nil {
				return err
			}

			// SeekReverse on targetRelationshipID must skip into user_0 and land on its LAST entry (00000002).
			id, err := cur.SeekReverse([]byte("user_1"), []byte("00000003"))
			if err != nil || string(id) != "00000002" {
				t.Fatalf("SeekReverse(user_1, 00000003) = (%q, %v), want 00000002", string(id), err)
			}

			if cur.getCurrentRelationshipID() != "user_0" {
				t.Fatalf("getCurrentRelationshipID() = %q, want user_0", cur.getCurrentRelationshipID())
			}

			// SeekForward and SeekReverse with empty relationshipID ("::id") must not panic.
			id, err = cur.SeekForward(nil, []byte("00000001"))
			if err != nil || string(id) != "00000001" {
				t.Fatalf("SeekForward(nil, 00000001) = (%q, %v), want 00000001", string(id), err)
			}

			id, err = cur.SeekReverse(nil, []byte("00000001"))
			if err != nil || string(id) != "00000001" {
				t.Fatalf("SeekReverse(nil, 00000001) = (%q, %v), want 00000001", string(id), err)
			}

			id, err = cur.SeekReverse([]byte("user_2"), []byte("99999999"))
			if err != nil || string(id) != "00000005" {
				t.Fatalf("SeekReverse(user_2, 99999999) = (%q, %v), want 00000005", string(id), err)
			}

			// Also via Cursor.Seek / Cursor.SeekReverse with "::id".
			mc, err := txn.Cursor(filter)
			if err != nil {
				return err
			}

			val, err := mc.Seek("::00000001")
			if err != nil || val.ID != "00000001" {
				t.Fatalf("Cursor.Seek(::00000001) = (%v, %v), want 00000001", val, err)
			}

			val, err = mc.SeekReverse("::00000001")
			if err != nil || val.ID != "00000001" {
				t.Fatalf("Cursor.SeekReverse(::00000001) = (%v, %v), want 00000001", val, err)
			}

			val, err = mc.SeekReverse("user_1::00000003")
			if err != nil || val.ID != "00000002" {
				t.Fatalf("Cursor.SeekReverse(user_1::00000003) = (%v, %v), want 00000002", val, err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}

		wantReverse := []string{"00000005", "00000004", "00000002", "00000001", "00000000"}
		gotReverse, pages := collectAllPagesValues(t, m, FilteringOpts{
			Filters: []Filter{filter},
			Limit:   2,
			Reverse: true,
		})
		if pages != 3 || !reflect.DeepEqual(gotReverse, wantReverse) {
			t.Fatalf("reverse paginated InverseMatch pages=%d ids=%v, want pages=3 ids=%v", pages, gotReverse, wantReverse)
		}
	})

	t.Run("missing relationshipKey returns ErrRelationshipNotFound", func(t *testing.T) {
		m := newCursorsTestDB(t)
		opts := NewFilteringOpts(filters.InverseMatch("missing_key", "user_0"))
		if _, _, err := m.GetFiltered(opts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("GetFiltered() err = %v, want ErrRelationshipNotFound", err)
		}
	})

	t.Run("empty sub-buckets skipped by First and Last", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000000", "00000001", "00000002", "00000003", "00000004", "00000005"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v0"),
				makeTestStruct("user_2", "c1", "g1", "v1"),
				makeTestStruct("user_3", "c1", "g1", "v2"),
				makeTestStruct("user_3", "c1", "g1", "v3"),
				makeTestStruct("user_4", "c1", "g1", "v4"),
				makeTestStruct("user_5", "c1", "g1", "v5"),
			},
		)
		deleteCursorsTestEntries(t, m, "00000000", "00000005")
		ensureEmptySubBuckets(t, m, "users", "user_1", "user_5")

		if first, err := m.GetFirst(NewFilteringOpts(filters.InverseMatch("users", "user_2"))); err != nil || first.ID != "00000002" {
			t.Fatalf("GetFirst(exclude user_2) = (%v, %v), want 00000002", first, err)
		}

		if last, err := m.GetLast(NewFilteringOpts(filters.InverseMatch("users", "user_4"))); err != nil || last.ID != "00000003" {
			t.Fatalf("GetLast(exclude user_4) = (%v, %v), want 00000003", last, err)
		}

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			skipTargetFirst, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_2"))
			if err != nil {
				return err
			}
			defer skipTargetFirst.teardown()

			if id, err := skipTargetFirst.First(); err != nil || string(id) != "00000002" {
				t.Fatalf("First(exclude user_2) = (%q, %v), want 00000002", string(id), err)
			}

			if id, err := skipTargetFirst.Last(); err != nil || string(id) != "00000004" {
				t.Fatalf("Last(exclude user_2) = (%q, %v), want 00000004", string(id), err)
			}

			skipTargetLast, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_4"))
			if err != nil {
				return err
			}
			defer skipTargetLast.teardown()

			if id, err := skipTargetLast.First(); err != nil || string(id) != "00000001" {
				t.Fatalf("First(exclude user_4) = (%q, %v), want 00000001", string(id), err)
			}

			if id, err := skipTargetLast.Last(); err != nil || string(id) != "00000003" {
				t.Fatalf("Last(exclude user_4) = (%q, %v), want 00000003", string(id), err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}

		deleteCursorsTestEntries(t, m, "00000002", "00000003", "00000004")
		ensureEmptySubBuckets(t, m, "users", "user_3", "user_4")

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			onlyTargetLive, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_2"))
			if err != nil {
				return err
			}
			defer onlyTargetLive.teardown()

			if _, err := onlyTargetLive.First(); err != Break {
				t.Fatalf("onlyTargetLive.First() err = %v, want Break", err)
			}

			if _, err := onlyTargetLive.Last(); err != Break {
				t.Fatalf("onlyTargetLive.Last() err = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction(onlyTargetLive) failed: %v", err)
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_1", "c1", "g1", "v0"),
		})

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			cur, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_0"))
			if err != nil {
				return err
			}
			defer cur.teardown()

			canceledTxn, cleanup := makeCanceledTxn(txn)
			defer cleanup()

			cur.txn = canceledTxn
			assertFilterCursorCanceled(t, "inverseMatchCursor", cur)
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}

func Test_Match_Nop_Multi_FilteringOpts(t *testing.T) {
	t.Run("NewFilteringOpts", func(t *testing.T) {
		empty := NewFilteringOpts()
		if empty.Limit != -1 || len(empty.Filters) != 0 || empty.LastID != "" || empty.Reverse {
			t.Fatalf("NewFilteringOpts() = %+v, want Limit=-1 and empty fields", empty)
		}

		f1 := filters.Match("users", "user_1")
		f2 := filters.Match("contacts", "c1")
		opts := NewFilteringOpts(f1, f2)
		if opts.Limit != -1 || len(opts.Filters) != 2 || opts.Filters[0] != f1 || opts.Filters[1] != f2 {
			t.Fatalf("NewFilteringOpts(f1, f2) = %+v, unexpected", opts)
		}
	})

	t.Run("nopCursor and MatchFilter missing relationshipID or key", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_1", "c1", "g1", "v0"),
		})

		missingKeyOpts := NewFilteringOpts(filters.Match("missing_key", "user_1"))
		if _, _, err := m.GetFiltered(missingKeyOpts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("GetFiltered(missingKey) err = %v, want ErrRelationshipNotFound", err)
		}

		missingIDOpts := NewFilteringOpts(filters.Match("users", "missing_user"))
		if es, _, err := m.GetFiltered(missingIDOpts); err != nil || len(es) != 0 {
			t.Fatalf("GetFiltered(missingID) = (%v, %v), want empty", es, err)
		}

		if _, err := m.GetFirst(missingIDOpts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetFirst(missingID) err = %v, want ErrEntryNotFound", err)
		}

		if _, err := m.GetLast(missingIDOpts); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("GetLast(missingID) err = %v, want ErrEntryNotFound", err)
		}

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			fc, err := newMatchCursor(txn, filters.Match("users", "missing_user"))
			if err != nil {
				return err
			}

			if _, ok := fc.(*nopCursor); !ok {
				t.Fatalf("newMatchCursor(missingID) returned %T, want *nopCursor", fc)
			}

			if fc.getCurrentRelationshipID() != "" {
				t.Fatalf("nopCursor.getCurrentRelationshipID() = %q, want empty", fc.getCurrentRelationshipID())
			}

			if _, err = fc.First(); err != Break {
				t.Fatalf("nopCursor.First() err = %v, want Break", err)
			}

			if _, err = fc.Last(); err != Break {
				t.Fatalf("nopCursor.Last() err = %v, want Break", err)
			}

			if _, err = fc.Next(); err != Break {
				t.Fatalf("nopCursor.Next() err = %v, want Break", err)
			}

			if _, err = fc.Prev(); err != Break {
				t.Fatalf("nopCursor.Prev() err = %v, want Break", err)
			}

			if _, err = fc.SeekForward(nil, []byte("00000000")); err != Break {
				t.Fatalf("nopCursor.SeekForward() err = %v, want Break", err)
			}

			if _, err = fc.SeekReverse(nil, []byte("00000000")); err != Break {
				t.Fatalf("nopCursor.SeekReverse() err = %v, want Break", err)
			}

			if ok, err := fc.HasForward([]byte("00000000")); err != nil || ok {
				t.Fatalf("nopCursor.HasForward() = (%v, %v), want (false, nil)", ok, err)
			}

			if ok, err := fc.HasReverse([]byte("00000000")); err != nil || ok {
				t.Fatalf("nopCursor.HasReverse() = (%v, %v), want (false, nil)", ok, err)
			}

			fc.teardown()

			fc.teardown()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("multiCursor and multiIDCursor forward, reverse, pagination, seek, and partial init failure", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_1", "c1", "g1", "v0"), // 00000000 - match
			makeTestStruct("user_1", "c2", "g1", "v1"), // 00000001
			makeTestStruct("user_1", "c1", "g2", "v2"), // 00000002 - match
			makeTestStruct("user_2", "c1", "g1", "v3"), // 00000003
			makeTestStruct("user_1", "c1", "g1", "v4"), // 00000004 - match
			makeTestStruct("user_1", "c1", "g3", "v5"), // 00000005 - match
		})

		fs := []Filter{
			filters.Match("users", "user_1"),
			filters.Match("contacts", "c1"),
			filters.InverseMatch("groups", "g9"),
		}
		wantForward := []string{"00000000", "00000002", "00000004", "00000005"}
		wantReverse := []string{"00000005", "00000004", "00000002", "00000000"}

		gotVals, valPages := collectAllPagesValues(t, m, FilteringOpts{Filters: fs, Limit: 2})
		if valPages != 2 || !reflect.DeepEqual(gotVals, wantForward) {
			t.Fatalf("multi forward pages=%d ids=%v, want pages=2 ids=%v", valPages, gotVals, wantForward)
		}

		gotValsRev, valRevPages := collectAllPagesValues(t, m, FilteringOpts{Filters: fs, Limit: 2, Reverse: true})
		if valRevPages != 2 || !reflect.DeepEqual(gotValsRev, wantReverse) {
			t.Fatalf("multi reverse pages=%d ids=%v, want pages=2 ids=%v", valRevPages, gotValsRev, wantReverse)
		}

		gotIDs, idPages := collectAllPagesIDs(t, m, FilteringOpts{Filters: fs, Limit: 2})
		if idPages != 2 || !reflect.DeepEqual(gotIDs, wantForward) {
			t.Fatalf("multi IDs forward pages=%d ids=%v, want pages=2 ids=%v", idPages, gotIDs, wantForward)
		}

		gotIDsRev, idRevPages := collectAllPagesIDs(t, m, FilteringOpts{Filters: fs, Limit: 2, Reverse: true})
		if idRevPages != 2 || !reflect.DeepEqual(gotIDsRev, wantReverse) {
			t.Fatalf("multi IDs reverse pages=%d ids=%v, want pages=2 ids=%v", idRevPages, gotIDsRev, wantReverse)
		}

		first, err := m.GetFirst(NewFilteringOpts(fs...))
		if err != nil || first.ID != "00000000" {
			t.Fatalf("GetFirst() = (%v, %v), want 00000000", first, err)
		}

		last, err := m.GetLast(NewFilteringOpts(fs...))
		if err != nil || last.ID != "00000005" {
			t.Fatalf("GetLast() = (%v, %v), want 00000005", last, err)
		}

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			if _, err = newMultiIDCursor(txn, nil); !errors.Is(err, ErrEmptyFilters) {
				t.Fatalf("newMultiIDCursor(nil) err = %v, want ErrEmptyFilters", err)
			}

			// Partial init failure cleanup: valid first filter + invalid second filter.
			badFilters := []Filter{
				filters.Match("users", "user_1"),
				filters.Match("missing_relationship", "x"),
			}
			if _, err = txn.Cursor(badFilters...); !errors.Is(err, ErrRelationshipNotFound) {
				t.Fatalf("Cursor(partial failure) err = %v, want ErrRelationshipNotFound", err)
			}

			if _, err = txn.IDCursor(badFilters...); !errors.Is(err, ErrRelationshipNotFound) {
				t.Fatalf("IDCursor(partial failure) err = %v, want ErrRelationshipNotFound", err)
			}

			var nilMatch *filters.MatchFilter
			if _, err = txn.Cursor(filters.Match("users", "user_1"), nilMatch); err == nil {
				t.Fatalf("Cursor(valid + typed-nil) succeeded, want error")
			}

			c, err := newMultiCursor(txn, fs)
			if err != nil {
				return err
			}

			mc := c.(*multiCursor[*testStruct])
			if mc.getCurrentRelationshipID() != "" {
				t.Fatalf("multiCursor.getCurrentRelationshipID() = %q, want empty", mc.getCurrentRelationshipID())
			}

			if got := collectCursorIDs(t, mc, false); !reflect.DeepEqual(got, wantForward) {
				t.Fatalf("multiCursor forward = %v, want %v", got, wantForward)
			}

			if got := collectCursorIDs(t, mc, true); !reflect.DeepEqual(got, wantReverse) {
				t.Fatalf("multiCursor reverse = %v, want %v", got, wantReverse)
			}

			// Seek across a non-matching primary entry (00000001) to next match (00000002).
			val, err := mc.Seek("::00000001")
			if err != nil || val.ID != "00000002" {
				t.Fatalf("multiCursor.Seek(::00000001) = (%v, %v), want 00000002", val, err)
			}

			// SeekReverse across a non-matching primary entry (00000001) to prev match (00000000).
			val, err = mc.SeekReverse("::00000001")
			if err != nil || val.ID != "00000000" {
				t.Fatalf("multiCursor.SeekReverse(::00000001) = (%v, %v), want 00000000", val, err)
			}

			if ok, err := mc.HasForward("00000002"); err != nil || !ok {
				t.Fatalf("multiCursor.HasForward(00000002) = (%v, %v), want true", ok, err)
			}

			if ok, err := mc.HasForward("00000001"); err != nil || ok {
				t.Fatalf("multiCursor.HasForward(00000001) = (%v, %v), want false", ok, err)
			}

			if ok, err := mc.HasReverse("00000004"); err != nil || !ok {
				t.Fatalf("multiCursor.HasReverse(00000004) = (%v, %v), want true", ok, err)
			}

			if ok, err := mc.HasReverse("00000003"); err != nil || ok {
				t.Fatalf("multiCursor.HasReverse(00000003) = (%v, %v), want false", ok, err)
			}

			idCur, err := txn.IDCursor(fs...)
			if err != nil {
				return err
			}

			if idCur.getCurrentRelationshipID() != "" {
				t.Fatalf("multiIDCursor.getCurrentRelationshipID() = %q, want empty", idCur.getCurrentRelationshipID())
			}

			if got := collectIDCursorIDs(t, idCur, false); !reflect.DeepEqual(got, wantForward) {
				t.Fatalf("multiIDCursor forward = %v, want %v", got, wantForward)
			}

			if got := collectIDCursorIDs(t, idCur, true); !reflect.DeepEqual(got, wantReverse) {
				t.Fatalf("multiIDCursor reverse = %v, want %v", got, wantReverse)
			}

			id, err := idCur.Seek("::00000001")
			if err != nil || id != "00000002" {
				t.Fatalf("multiIDCursor.Seek(::00000001) = (%q, %v), want 00000002", id, err)
			}

			id, err = idCur.SeekReverse("::00000001")
			if err != nil || id != "00000000" {
				t.Fatalf("multiIDCursor.SeekReverse(::00000001) = (%q, %v), want 00000000", id, err)
			}

			mid := idCur.(*multiIDCursor[*testStruct])
			if ok, err := mid.HasForward("00000004"); err != nil || !ok {
				t.Fatalf("multiIDCursor.HasForward(00000004) = (%v, %v), want true", ok, err)
			}

			if ok, err := mid.HasReverse("00000001"); err != nil || ok {
				t.Fatalf("multiIDCursor.HasReverse(00000001) = (%v, %v), want false", ok, err)
			}

			mc.teardown()
			mid.teardown()
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("canceled context on matchCursor and multiIDCursor", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_1", "c1", "g1", "v0"),
		})

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			canceledTxn, cleanup := makeCanceledTxn(txn)
			defer cleanup()

			fc, err := newMatchCursor(txn, filters.Match("users", "user_1"))
			if err != nil {
				return err
			}

			mc, ok := fc.(*matchCursor[*testStruct])
			if !ok {
				t.Fatalf("newMatchCursor() returned %T, want *matchCursor", fc)
			}
			defer mc.teardown()

			mc.txn = canceledTxn
			assertFilterCursorCanceled(t, "matchCursor", mc)

			mid, err := newMultiIDCursor(txn, []Filter{
				filters.Match("users", "user_1"),
				filters.Match("contacts", "c1"),
			})
			if err != nil {
				return err
			}
			defer mid.teardown()

			mid.txn = canceledTxn
			assertMultiIDCursorCanceled(t, mid)
			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}

func assertFilterCursorClosed(t *testing.T, name string, fc filterCursor) {
	t.Helper()
	if _, err := fc.First(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.First() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.Last(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Last() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.Next(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Next() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.Prev(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Prev() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.SeekForward([]byte("user_1"), []byte("00000000")); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.SeekForward() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.SeekReverse([]byte("user_1"), []byte("00000000")); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.SeekReverse() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.HasForward([]byte("00000000")); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.HasForward() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := fc.HasReverse([]byte("00000000")); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.HasReverse() after teardown = %v, want ErrIsClosed", name, err)
	}
}

func assertCursorClosed(t *testing.T, name string, c Cursor[*testStruct]) {
	t.Helper()
	if _, err := c.First(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.First() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Last(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Last() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Next(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Next() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Prev(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Prev() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Seek("00000000"); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Seek() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.SeekReverse("00000000"); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.SeekReverse() after teardown = %v, want ErrIsClosed", name, err)
	}
}

func assertIDCursorClosed(t *testing.T, name string, c IDCursor) {
	t.Helper()
	if _, err := c.First(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.First() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Last(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Last() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Next(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Next() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Prev(); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Prev() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.Seek("00000000"); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.Seek() after teardown = %v, want ErrIsClosed", name, err)
	}

	if _, err := c.SeekReverse("00000000"); !errors.Is(err, ErrIsClosed) {
		t.Fatalf("%s.SeekReverse() after teardown = %v, want ErrIsClosed", name, err)
	}
}

func Test_Cursor_Teardown_ReturnsErrIsClosed(t *testing.T) {
	m := newCursorsTestDB(t)
	seedCursorsTestEntries(t, m, []testStruct{
		makeTestStruct("user_1", "c1", "g1", "v0"),
		makeTestStruct("user_2", "c2", "g2", "v1"),
	})

	err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		inv, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_1"))
		if err != nil {
			return err
		}
		if _, err = inv.First(); err != nil {
			return err
		}
		inv.teardown()
		if inv.parent != nil || inv.bktCur != nil || inv.cur != nil || inv.matchCur != nil || inv.targetRelationshipID != nil || inv.currentRelationshipID != nil {
			t.Fatalf("inverseMatchCursor.teardown() left non-nil fields")
		}
		assertFilterCursorClosed(t, "inverseMatchCursor", inv)

		mc, err := newMatchCursor(txn, filters.Match("users", "user_1"))
		if err != nil {
			return err
		}
		mc.teardown()
		assertFilterCursorClosed(t, "matchCursor", mc)

		cc, err := newKeyComparisonCursor(txn, filters.Comparison("users", nil))
		if err != nil {
			return err
		}
		if _, err = cc.First(); err != nil {
			return err
		}
		cc.teardown()
		if cc.parent != nil || cc.bktCur != nil || cc.cur != nil || cc.isMatch != nil || cc.currentRelationshipID != nil {
			t.Fatalf("comparisonCursor.teardown() left non-nil fields")
		}
		assertFilterCursorClosed(t, "comparisonCursor", cc)

		bcc, err := newBaseComparisonCursor(txn, filters.Comparison("", nil))
		if err != nil {
			return err
		}
		bcc.teardown()
		assertFilterCursorClosed(t, "baseComparisonCursor", bcc)

		bc, err := newBaseCursor(txn)
		if err != nil {
			return err
		}
		bc.teardown()
		assertCursorClosed(t, "baseCursor", bc)

		bic, err := newBaseIDCursor(txn)
		if err != nil {
			return err
		}
		bic.teardown()
		assertIDCursorClosed(t, "baseIDCursor", bic)

		multi, err := newMultiCursor(txn, []Filter{filters.Match("users", "user_1")})
		if err != nil {
			return err
		}
		multi.teardown()
		assertCursorClosed(t, "multiCursor", multi)

		multic := multi.(*multiCursor[*testStruct])
		if _, err = multic.HasForward("00000000"); !errors.Is(err, ErrIsClosed) {
			t.Fatalf("multiCursor.HasForward() after teardown = %v, want ErrIsClosed", err)
		}
		if _, err = multic.HasReverse("00000000"); !errors.Is(err, ErrIsClosed) {
			t.Fatalf("multiCursor.HasReverse() after teardown = %v, want ErrIsClosed", err)
		}

		mid, err := newMultiIDCursor(txn, []Filter{filters.Match("users", "user_1")})
		if err != nil {
			return err
		}
		mid.teardown()
		assertIDCursorClosed(t, "multiIDCursor", mid)
		if _, err = mid.HasForward("00000000"); !errors.Is(err, ErrIsClosed) {
			t.Fatalf("multiIDCursor.HasForward() after teardown = %v, want ErrIsClosed", err)
		}
		if _, err = mid.HasReverse("00000000"); !errors.Is(err, ErrIsClosed) {
			t.Fatalf("multiIDCursor.HasReverse() after teardown = %v, want ErrIsClosed", err)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("ReadTransaction() failed: %v", err)
	}
}

func Test_Cursor_BugRegressions(t *testing.T) {
	t.Run("inverseMatchCursor nextBucket and prevBucket skip matching first or last bucket without looping", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_0", "c0", "g0", "v0"),
			makeTestStruct("user_1", "c1", "g1", "v1"),
		})

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			invFirst, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_0"))
			if err != nil {
				return err
			}
			defer invFirst.teardown()

			key, err := invFirst.nextBucket()
			if err != nil || string(key) != "user_1" {
				t.Fatalf("nextBucket() = (%q, %v), want (user_1, nil)", string(key), err)
			}

			invLast, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_1"))
			if err != nil {
				return err
			}
			defer invLast.teardown()

			key, err = invLast.prevBucket()
			if err != nil || string(key) != "user_0" {
				t.Fatalf("prevBucket() = (%q, %v), want (user_0, nil)", string(key), err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("inverseMatchCursor nextBucket and prevBucket terminate on empty relationship bucket with empty target", func(t *testing.T) {
		m := newCursorsTestDB(t)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			inv, err := newInverseMatchCursor(txn, filters.InverseMatch("users", ""))
			if err != nil {
				return err
			}
			defer inv.teardown()

			if _, err = inv.nextBucket(); err != Break {
				t.Fatalf("nextBucket() on empty bucket = %v, want Break", err)
			}

			if _, err = inv.prevBucket(); err != Break {
				t.Fatalf("prevBucket() on empty bucket = %v, want Break", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("has with empty entryID against empty bucket", func(t *testing.T) {
		m := newCursorsTestDB(t)
		ensureEmptySubBuckets(t, m, "users", "user_0")

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			inv, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_0"))
			if err != nil {
				return err
			}
			defer inv.teardown()

			if ok, err := inv.HasForward([]byte{}); err != nil || !ok {
				t.Fatalf("inverseMatchCursor.HasForward(empty) = (%v, %v), want (true, nil)", ok, err)
			}

			fc, err := newMatchCursor(txn, filters.Match("users", "user_0"))
			if err != nil {
				return err
			}
			defer fc.teardown()

			if ok, err := fc.HasForward([]byte{}); err != nil || ok {
				t.Fatalf("matchCursor.HasForward(empty) = (%v, %v), want (false, nil)", ok, err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("stale cursor state cleared after setNextCursor and setPrevCursor Break", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_0", "c0", "g0", "v0"),
			makeTestStruct("user_1", "c1", "g1", "v1"),
		})

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			inv, err := newInverseMatchCursor(txn, filters.InverseMatch("users", "user_0"))
			if err != nil {
				return err
			}
			defer inv.teardown()

			if _, err = inv.First(); err != nil {
				return err
			}
			if _, err = inv.Next(); err != Break {
				t.Fatalf("inverseMatchCursor.Next() = %v, want Break", err)
			}
			if inv.cur != nil || inv.currentRelationshipID != nil {
				t.Fatalf("inverseMatchCursor state not cleared after Break: cur=%v rel=%q", inv.cur, inv.currentRelationshipID)
			}
			if id, err := inv.SeekForward([]byte("user_1"), []byte("00000001")); err != nil || string(id) != "00000001" {
				t.Fatalf("inverseMatchCursor.SeekForward after Break = (%q, %v), want (00000001, nil)", string(id), err)
			}
			if _, err = inv.Prev(); err != Break {
				t.Fatalf("inverseMatchCursor.Prev() = %v, want Break", err)
			}
			if inv.cur != nil || inv.currentRelationshipID != nil {
				t.Fatalf("inverseMatchCursor state not cleared after Prev Break: cur=%v rel=%q", inv.cur, inv.currentRelationshipID)
			}

			cc, err := newKeyComparisonCursor(txn, filters.Comparison("users", nil))
			if err != nil {
				return err
			}
			defer cc.teardown()

			if _, err = cc.Last(); err != nil {
				return err
			}
			if _, err = cc.Next(); err != Break {
				t.Fatalf("comparisonCursor.Next() = %v, want Break", err)
			}
			if cc.cur != nil || cc.currentRelationshipID != nil {
				t.Fatalf("comparisonCursor state not cleared after Next Break: cur=%v rel=%q", cc.cur, cc.currentRelationshipID)
			}
			if id, err := cc.SeekForward([]byte("user_1"), []byte("00000001")); err != nil || string(id) != "00000001" {
				t.Fatalf("comparisonCursor.SeekForward after Break = (%q, %v), want (00000001, nil)", string(id), err)
			}
			if _, err = cc.Prev(); err != nil {
				return err
			}
			if _, err = cc.Prev(); err != Break {
				t.Fatalf("comparisonCursor.Prev() = %v, want Break", err)
			}
			if cc.cur != nil || cc.currentRelationshipID != nil {
				t.Fatalf("comparisonCursor state not cleared after Prev Break: cur=%v rel=%q", cc.cur, cc.currentRelationshipID)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("comparison cursors check isDone inside match loops", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntries(t, m, []testStruct{
			makeTestStruct("user_0", "c0", "g0", "v0"),
			makeTestStruct("user_1", "c1", "g1", "v1"),
		})

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			ctx, cancel := context.WithCancel(context.Background())
			cancelTxn := *txn
			cancelTxn.cc = newContextContainer(ctx)
			defer cancelTxn.cc.Close()

			cc, err := newKeyComparisonCursor(&cancelTxn, filters.Comparison("users", func(string) (bool, error) {
				cancel()
				<-cancelTxn.cc.Done()
				return false, nil
			}))
			if err != nil {
				return err
			}
			defer cc.teardown()

			if _, err = cc.First(); !errors.Is(err, context.Canceled) {
				t.Fatalf("comparisonCursor.First() mid-loop cancel = %v, want context.Canceled", err)
			}

			ctx2, cancel2 := context.WithCancel(context.Background())
			cancelTxn2 := *txn
			cancelTxn2.cc = newContextContainer(ctx2)
			defer cancelTxn2.cc.Close()

			bcc, err := newBaseComparisonCursor(&cancelTxn2, filters.Comparison("", func(string) (bool, error) {
				cancel2()
				<-cancelTxn2.cc.Done()
				return false, nil
			}))
			if err != nil {
				return err
			}
			defer bcc.teardown()

			if _, err = bcc.Last(); !errors.Is(err, context.Canceled) {
				t.Fatalf("baseComparisonCursor.Last() mid-loop cancel = %v, want context.Canceled", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}

func Test_Base_And_MultiCursor_Hardening(t *testing.T) {
	t.Run("newBaseCursor and newBaseIDCursor error on canceled txn", func(t *testing.T) {
		m := newCursorsTestDB(t)
		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			canceledTxn, cleanup := makeCanceledTxn(txn)
			defer cleanup()

			if _, err = newBaseCursor(canceledTxn); !errors.Is(err, context.Canceled) {
				t.Fatalf("newBaseCursor(canceled) = %v, want context.Canceled", err)
			}

			if _, err = newBaseIDCursor(canceledTxn); !errors.Is(err, context.Canceled) {
				t.Fatalf("newBaseIDCursor(canceled) = %v, want context.Canceled", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("multiCursor getBytes error on missing entry", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001"},
			[]testStruct{makeTestStruct("user_1", "c1", "g1", "v1")},
		)

		// Delete the raw entry from entriesBktKey while leaving its relationship index intact.
		err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			entriesBkt, bktErr := txn.getEntriesBucket()
			if bktErr != nil {
				return bktErr
			}

			return entriesBkt.Delete([]byte("00000001"))
		})
		if err != nil {
			t.Fatalf("delete raw entry failed: %v", err)
		}

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var cur Cursor[*testStruct]
			if cur, err = newMultiCursor(txn, []Filter{filters.Match("users", "user_1")}); err != nil {
				return err
			}

			if _, err = cur.First(); !errors.Is(err, ErrEntryNotFound) {
				t.Fatalf("multiCursor.First() on missing entry = %v, want ErrEntryNotFound", err)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("multiIDCursor secondary errors, Seek/SeekReverse errors, and HasForward primary miss", func(t *testing.T) {
		m := newCursorsTestDB(t)
		seedCursorsTestEntriesWithIDs(t, m,
			[]string{"00000001", "00000002"},
			[]testStruct{
				makeTestStruct("user_1", "c1", "g1", "v1"),
				makeTestStruct("user_1", "c2", "g2", "v2"),
			},
		)

		var (
			wantErr = errors.New("secondary comparison failed")
			fsErr   = []Filter{
				filters.Match("users", "user_1"),
				filters.Comparison("contacts", func(string) (bool, error) {
					return false, wantErr
				}),
			}
		)

		err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			var midErr *multiIDCursor[*testStruct]
			if midErr, err = newMultiIDCursor(txn, fsErr); err != nil {
				return err
			}
			defer midErr.teardown()

			if _, err = midErr.First(); !errors.Is(err, wantErr) {
				t.Fatalf("multiIDCursor.First() secondary err = %v, want %v", err, wantErr)
			}

			if _, err = midErr.Last(); !errors.Is(err, wantErr) {
				t.Fatalf("multiIDCursor.Last() secondary err = %v, want %v", err, wantErr)
			}

			if _, err = midErr.Seek("::00000001"); !errors.Is(err, wantErr) {
				t.Fatalf("multiIDCursor.Seek() secondary err = %v, want %v", err, wantErr)
			}

			if _, err = midErr.SeekReverse("::00000002"); !errors.Is(err, wantErr) {
				t.Fatalf("multiIDCursor.SeekReverse() secondary err = %v, want %v", err, wantErr)
			}

			var mid *multiIDCursor[*testStruct]
			mid, err = newMultiIDCursor(txn, []Filter{
				filters.Match("users", "user_1"),
				filters.Match("contacts", "c1"),
			})
			if err != nil {
				return err
			}
			defer mid.teardown()

			if _, err = mid.Seek("::99999999"); err != Break {
				t.Fatalf("multiIDCursor.Seek(99999999) = %v, want Break", err)
			}

			if _, err = mid.SeekReverse("::99999999"); err != Break {
				t.Fatalf("multiIDCursor.SeekReverse(99999999) = %v, want Break", err)
			}

			if ok, hasErr := mid.HasForward("99999999"); hasErr != nil || ok {
				t.Fatalf("multiIDCursor.HasForward(99999999) = (%v, %v), want (false, nil)", ok, hasErr)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})
}

func newMemBackendInitializer() (out *memBackendInitializer) {
	var init memBackendInitializer
	return &init
}

type memBackendInitializer struct{}

func (i *memBackendInitializer) New(string) (db backend.Backend, err error) {
	return newMemBackend(), nil
}

func newMemBackend() (out *memBackend) {
	var b memBackend
	b.root = newMemBackendBucket()
	return &b
}

type memBackend struct {
	mux  sync.Mutex
	root *memBackendBucket
}

func (b *memBackend) Transaction(fn func(backend.Transaction) error) (err error) {
	b.mux.Lock()
	defer b.mux.Unlock()
	txn := memBackendTxn{root: b.root}
	return fn(&txn)
}

func (b *memBackend) ReadTransaction(fn func(backend.Transaction) error) (err error) {
	b.mux.Lock()
	defer b.mux.Unlock()
	txn := memBackendTxn{root: b.root}
	return fn(&txn)
}

func (b *memBackend) Close() (err error) {
	return nil
}

type memBackendTxn struct {
	root *memBackendBucket
}

func (t *memBackendTxn) GetBucket(key []byte) (bkt backend.Bucket) {
	return t.root.GetBucket(key)
}

func (t *memBackendTxn) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	return t.root.GetOrCreateBucket(key)
}

func (t *memBackendTxn) DeleteBucket(key []byte) (err error) {
	return t.root.DeleteBucket(key)
}

func newMemBackendBucket() (out *memBackendBucket) {
	var b memBackendBucket
	b.data = make(map[string][]byte)
	b.subBuckets = make(map[string]*memBackendBucket)
	return &b
}

type memBackendBucket struct {
	data       map[string][]byte
	subBuckets map[string]*memBackendBucket
}

func (b *memBackendBucket) GetBucket(key []byte) (bkt backend.Bucket) {
	sub, ok := b.subBuckets[string(key)]
	if !ok {
		return nil
	}

	return sub
}

func (b *memBackendBucket) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	k := string(key)
	if sub, ok := b.subBuckets[k]; ok {
		return sub, nil
	}

	sub := newMemBackendBucket()
	b.subBuckets[k] = sub
	return sub, nil
}

func (b *memBackendBucket) DeleteBucket(key []byte) (err error) {
	delete(b.subBuckets, string(key))
	return nil
}

func (b *memBackendBucket) Get(key []byte) (value []byte) {
	val, ok := b.data[string(key)]
	if !ok {
		return nil
	}

	return bytes.Clone(val)
}

func (b *memBackendBucket) Put(key, value []byte) (err error) {
	b.data[string(key)] = bytes.Clone(value)
	return nil
}

func (b *memBackendBucket) Delete(key []byte) (err error) {
	delete(b.data, string(key))
	return nil
}

func (b *memBackendBucket) ForEach(fn func(key, value []byte) error) (err error) {
	keys := make([]string, 0, len(b.data))
	for k := range b.data {
		keys = append(keys, k)
	}

	sort.Strings(keys)
	for _, k := range keys {
		if err = fn([]byte(k), bytes.Clone(b.data[k])); err != nil {
			return err
		}
	}

	return nil
}

func (b *memBackendBucket) Cursor() (cur backend.Cursor) {
	items := make([]memCursorItem, 0, len(b.data)+len(b.subBuckets))
	for k, v := range b.data {
		items = append(items, memCursorItem{
			key: []byte(k),
			val: bytes.Clone(v),
		})
	}

	for k := range b.subBuckets {
		items = append(items, memCursorItem{
			key: []byte(k),
		})
	}

	sort.Slice(items, func(i, j int) bool {
		return bytes.Compare(items[i].key, items[j].key) < 0
	})

	return newMemBackendCursor(items)
}

type memCursorItem struct {
	key []byte
	val []byte
}

func newMemBackendCursor(items []memCursorItem) (out *memBackendCursor) {
	var c memBackendCursor
	c.items = items
	c.idx = -1
	return &c
}

type memBackendCursor struct {
	items []memCursorItem
	idx   int
}

func (c *memBackendCursor) First() (key, value []byte) {
	if len(c.items) == 0 {
		c.idx = -1
		return nil, nil
	}

	c.idx = 0
	return c.items[0].key, c.items[0].val
}

func (c *memBackendCursor) Last() (key, value []byte) {
	if len(c.items) == 0 {
		c.idx = -1
		return nil, nil
	}

	c.idx = len(c.items) - 1
	return c.items[c.idx].key, c.items[c.idx].val
}

func (c *memBackendCursor) Seek(seekTo []byte) (key, value []byte) {
	idx := sort.Search(len(c.items), func(i int) bool {
		return bytes.Compare(c.items[i].key, seekTo) >= 0
	})
	if idx >= len(c.items) {
		c.idx = len(c.items)
		return nil, nil
	}

	c.idx = idx
	return c.items[idx].key, c.items[idx].val
}

func (c *memBackendCursor) Next() (key, value []byte) {
	if c.idx+1 >= len(c.items) {
		c.idx = len(c.items)
		return nil, nil
	}

	c.idx++
	return c.items[c.idx].key, c.items[c.idx].val
}

func (c *memBackendCursor) Prev() (key, value []byte) {
	if c.idx <= 0 || c.idx >= len(c.items) {
		c.idx = -1
		return nil, nil
	}

	c.idx--
	return c.items[c.idx].key, c.items[c.idx].val
}
