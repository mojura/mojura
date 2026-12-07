package mojura

import (
	"context"
	stderrors "errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/gdbu/errors"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/filters"
)

type threeSlotEntry struct {
	Entry

	Rels       Relationships `json:"rels"`
	CustomRels bool          `json:"customRels"`
	Value      string        `json:"value"`
}

func (e *threeSlotEntry) GetRelationships() (r Relationships) {
	if e != nil && e.CustomRels {
		return e.Rels
	}

	return make(Relationships, 3)
}

func newTestDB(t *testing.T, opts Opts, relationships ...string) *Mojura[*testStruct] {
	t.Helper()
	m, err := New[*testStruct](opts, relationships...)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	t.Cleanup(func() {
		_ = m.Close()
	})

	return m
}

func Test_Core_New_InitFailures(t *testing.T) {
	t.Run("invalid opts", func(t *testing.T) {
		m, err := New[*testStruct](Opts{}, "users", "contacts", "groups", "tags")
		if err == nil {
			_ = m.Close()
			t.Fatal("New() with empty Opts succeeded unexpectedly")
		}

		if m != nil {
			t.Fatalf("New() returned non-nil *Mojura on failure: %v", m)
		}
	})

	t.Run("too many relationships", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("test", dir)
		m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags", "extra")
		if !stderrors.Is(err, ErrInvalidNumberOfRelationships) {
			if m != nil {
				_ = m.Close()
			}
			t.Fatalf("New() error = %v, want ErrInvalidNumberOfRelationships", err)
		}

		if m != nil {
			t.Fatalf("New() returned non-nil *Mojura on failure")
		}
	})

	t.Run("too few relationships", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("test", dir)
		m, err := New[*testStruct](opts, "users")
		if !stderrors.Is(err, ErrInvalidNumberOfRelationships) {
			if m != nil {
				_ = m.Close()
			}
			t.Fatalf("New() error = %v, want ErrInvalidNumberOfRelationships", err)
		}
	})

	t.Run("invalid dir", func(t *testing.T) {
		dir := t.TempDir()
		filePath := filepath.Join(dir, "not-a-dir")
		if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
			t.Fatalf("WriteFile() failed: %v", err)
		}

		opts := MakeOpts("test", filePath)
		m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
		if err == nil {
			_ = m.Close()
			t.Fatal("New() with file path as Dir succeeded unexpectedly")
		}

		if m != nil {
			t.Fatalf("New() returned non-nil *Mojura on failure")
		}
	})

	t.Run("cleanup after backend open on kiroku failure", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("test", dir)
		// Block kiroku.NewProducer by creating a directory where test.kir should be.
		kirPath := filepath.Join(dir, opts.FullName()+".kir")
		if err := os.MkdirAll(kirPath, 0o755); err != nil {
			t.Fatalf("MkdirAll() failed: %v", err)
		}

		m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
		if err == nil {
			_ = m.Close()
			t.Fatal("New() with blocked .kir path succeeded unexpectedly")
		}

		if m != nil {
			t.Fatalf("New() returned non-nil *Mojura on failure")
		}
	})
}

func Test_Core_Close_IdempotentAndPostCloseErrors(t *testing.T) {
	dir := t.TempDir()
	m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

	if err := m.Close(); err != nil {
		t.Fatalf("first Close() failed: %v", err)
	}

	if err := m.Close(); !stderrors.Is(err, errors.ErrIsClosed) {
		t.Fatalf("second Close() error = %v, want ErrIsClosed", err)
	}

	type testcase struct {
		name string
		call func() error
	}

	var tests = []testcase{
		{
			name: "Transaction",
			call: func() error {
				return m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error {
					return nil
				})
			},
		},
		{
			name: "ReadTransaction",
			call: func() error {
				return m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
					return nil
				})
			},
		},
		{
			name: "Snapshot",
			call: func() error {
				return m.Snapshot(context.Background())
			},
		},
		{
			name: "Reindex",
			call: func() error {
				return m.Reindex(context.Background())
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); !stderrors.Is(err, errors.ErrIsClosed) {
				t.Fatalf("%s() after Close() error = %v, want ErrIsClosed", tt.name, err)
			}
		})
	}
}

func Test_Core_GetFirst_GetLast_NilOpts(t *testing.T) {
	dir := t.TempDir()
	m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

	if _, err := m.GetFirst(nil); !stderrors.Is(err, ErrEntryNotFound) {
		t.Fatalf("GetFirst(nil) on empty DB error = %v, want ErrEntryNotFound", err)
	}

	if _, err := m.GetLast(nil); !stderrors.Is(err, ErrEntryNotFound) {
		t.Fatalf("GetLast(nil) on empty DB error = %v, want ErrEntryNotFound", err)
	}

	firstIn := makeTestStruct("u1", "c1", "g1", "first")
	firstCreated, err := m.New(&firstIn)
	if err != nil {
		t.Fatalf("New(first) failed: %v", err)
	}

	secondIn := makeTestStruct("u2", "c2", "g2", "second")
	secondCreated, err := m.New(&secondIn)
	if err != nil {
		t.Fatalf("New(second) failed: %v", err)
	}

	gotFirst, err := m.GetFirst(nil)
	if err != nil {
		t.Fatalf("GetFirst(nil) failed: %v", err)
	}

	if gotFirst.ID != firstCreated.ID || gotFirst.Value != "first" {
		t.Fatalf("GetFirst(nil) = %+v, want ID=%q Value=%q", gotFirst, firstCreated.ID, "first")
	}

	gotLast, err := m.GetLast(nil)
	if err != nil {
		t.Fatalf("GetLast(nil) failed: %v", err)
	}

	if gotLast.ID != secondCreated.ID || gotLast.Value != "second" {
		t.Fatalf("GetLast(nil) = %+v, want ID=%q Value=%q", gotLast, secondCreated.ID, "second")
	}
}

func Test_Core_AppendFiltered_LimitZeroPreservesInput(t *testing.T) {
	dir := t.TempDir()
	m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

	entry := makeTestStruct("u1", "c1", "g1", "stored")
	if _, err := m.New(&entry); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	existing := newTestStruct("u0", "c0", "g0", "existing")
	existing.ID = "preexisting"
	inEntries := []*testStruct{existing}

	gotEntries, lastID, err := m.AppendFiltered(inEntries, &FilteringOpts{Limit: 0})
	if err != nil {
		t.Fatalf("AppendFiltered(Limit: 0) failed: %v", err)
	}

	if lastID != "" {
		t.Fatalf("AppendFiltered(Limit: 0) lastID = %q, want empty", lastID)
	}

	if len(gotEntries) != 1 || gotEntries[0] != existing {
		t.Fatalf("AppendFiltered(Limit: 0) = %v, want preserved input slice %v", gotEntries, inEntries)
	}

	inIDs := []string{"preexisting-1", "preexisting-2"}
	gotIDs, lastID, err := m.AppendFilteredIDs(inIDs, &FilteringOpts{Limit: 0})
	if err != nil {
		t.Fatalf("AppendFilteredIDs(Limit: 0) failed: %v", err)
	}

	if lastID != "" {
		t.Fatalf("AppendFilteredIDs(Limit: 0) lastID = %q, want empty", lastID)
	}

	if !reflect.DeepEqual(gotIDs, inIDs) {
		t.Fatalf("AppendFilteredIDs(Limit: 0) = %v, want %v", gotIDs, inIDs)
	}
}

func Test_Core_Delete_ValidationAndNotFound(t *testing.T) {
	dir := t.TempDir()
	m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

	if _, err := m.Delete(""); !stderrors.Is(err, ErrEmptyEntryID) {
		t.Fatalf("Delete(\"\") error = %v, want ErrEmptyEntryID", err)
	}

	if _, err := m.Delete("missing-id"); !stderrors.Is(err, ErrEntryNotFound) {
		t.Fatalf("Delete(\"missing-id\") error = %v, want ErrEntryNotFound", err)
	}
}

func Test_Core_Rollbacks(t *testing.T) {
	t.Run("New rollback of CurrentIndex when insert fails", func(t *testing.T) {
		dir := t.TempDir()
		m, err := New[*threeSlotEntry](MakeOpts("test", dir), "k0", "k1", "k2")
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}
		t.Cleanup(func() {
			_ = m.Close()
		})

		first, err := m.New(&threeSlotEntry{Value: "one"})
		if err != nil {
			t.Fatalf("New(first) failed: %v", err)
		}

		if first.ID != "00000000" {
			t.Fatalf("first.ID = %q, want %q", first.ID, "00000000")
		}

		// Force put failure inside the same transaction to verify CurrentIndex rolls back.
		var second *threeSlotEntry
		err = m.Transaction(context.Background(), func(txn *Transaction[*threeSlotEntry]) error {
			invalid := &threeSlotEntry{
				CustomRels: true,
				Rels:       Relationships{{"a"}, {"b"}, {"c"}, {"too-many"}},
				Value:      "invalid",
			}

			if _, newErr := txn.New(invalid); !stderrors.Is(newErr, ErrInvalidNumberOfRelationships) {
				t.Fatalf("txn.New(invalid) error = %v, want ErrInvalidNumberOfRelationships", newErr)
			}

			var okErr error
			second, okErr = txn.New(&threeSlotEntry{Value: "two"})
			return okErr
		})
		if err != nil {
			t.Fatalf("Transaction() failed: %v", err)
		}

		if second.ID != "00000001" {
			t.Fatalf("second.ID = %q, want %q after CurrentIndex rollback", second.ID, "00000001")
		}
	})

	t.Run("Update callback error rollback", func(t *testing.T) {
		dir := t.TempDir()
		m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

		orig := makeTestStruct("u1", "c1", "g1", "original")
		created, err := m.New(&orig)
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		callbackErr := stderrors.New("abort update")
		if _, err = m.Update(created.ID, func(v *testStruct) error {
			v.Value = "mutated"
			v.UserID = "u2"
			return callbackErr
		}); !stderrors.Is(err, callbackErr) {
			t.Fatalf("Update() error = %v, want %v", err, callbackErr)
		}

		got, err := m.Get(created.ID)
		if err != nil {
			t.Fatalf("Get() after rolled back Update failed: %v", err)
		}

		if got.Value != "original" || got.UserID != "u1" {
			t.Fatalf("Get() after rolled back Update = %+v, want Value=original UserID=u1", got)
		}

		byOldUser, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u1")))
		if err != nil {
			t.Fatalf("GetFilteredIDs(u1) failed: %v", err)
		}

		if !reflect.DeepEqual(byOldUser, []string{created.ID}) {
			t.Fatalf("GetFilteredIDs(u1) = %v, want [%s]", byOldUser, created.ID)
		}
	})
}

func Test_Core_updateRelationships_LengthMismatches(t *testing.T) {
	dir := t.TempDir()
	m, err := New[*threeSlotEntry](MakeOpts("test", dir), "k0", "k1", "k2")
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}
	t.Cleanup(func() {
		_ = m.Close()
	})

	// Seed entry with 1 relationship slot (shorter than m.relationships length 3).
	entry, err := m.Put("e1", &threeSlotEntry{
		CustomRels: true,
		Rels:       Relationships{{"v0"}},
		Value:      "initial",
	})
	if err != nil {
		t.Fatalf("Put(1 slot) failed: %v", err)
	}

	// Update with longer new (3 slots) vs orig (1 slot).
	_, err = m.Update(entry.ID, func(v *threeSlotEntry) error {
		v.CustomRels = true
		v.Rels = Relationships{{"v0"}, {"v1"}, {"v2"}}
		return nil
	})
	if err != nil {
		t.Fatalf("Update(1 -> 3 slots) failed: %v", err)
	}

	for _, pair := range [][2]string{{"k0", "v0"}, {"k1", "v1"}, {"k2", "v2"}} {
		ids, _, fErr := m.GetFilteredIDs(NewFilteringOpts(filters.Match(pair[0], pair[1])))
		if fErr != nil {
			t.Fatalf("GetFilteredIDs(%s=%s) failed: %v", pair[0], pair[1], fErr)
		}

		if !reflect.DeepEqual(ids, []string{"e1"}) {
			t.Fatalf("GetFilteredIDs(%s=%s) = %v, want [e1]", pair[0], pair[1], ids)
		}
	}

	// Update with shorter new (1 slot) vs orig (3 slots) must unset slots 1 and 2.
	_, err = m.Update(entry.ID, func(v *threeSlotEntry) error {
		v.CustomRels = true
		v.Rels = Relationships{{"v0"}}
		return nil
	})
	if err != nil {
		t.Fatalf("Update(3 -> 1 slot) failed: %v", err)
	}

	idsK0, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match("k0", "v0")))
	if err != nil || !reflect.DeepEqual(idsK0, []string{"e1"}) {
		t.Fatalf("GetFilteredIDs(k0=v0) = (%v, %v), want ([e1], nil)", idsK0, err)
	}

	for _, pair := range [][2]string{{"k1", "v1"}, {"k2", "v2"}} {
		ids, _, fErr := m.GetFilteredIDs(NewFilteringOpts(filters.Match(pair[0], pair[1])))
		if fErr != nil {
			t.Fatalf("GetFilteredIDs(%s=%s) failed: %v", pair[0], pair[1], fErr)
		}

		if len(ids) != 0 {
			t.Fatalf("GetFilteredIDs(%s=%s) = %v, want empty", pair[0], pair[1], ids)
		}
	}

	// Update with len(new) > len(m.relationships) must return ErrInvalidNumberOfRelationships.
	_, err = m.Update(entry.ID, func(v *threeSlotEntry) error {
		v.CustomRels = true
		v.Rels = Relationships{{"v0"}, {"v1"}, {"v2"}, {"v3"}}
		return nil
	})
	if !stderrors.Is(err, ErrInvalidNumberOfRelationships) {
		t.Fatalf("Update(too many slots) error = %v, want ErrInvalidNumberOfRelationships", err)
	}
}

func Test_Core_Exists_ForEachID_And_IsMirror(t *testing.T) {
	t.Run("Exists and ForEachID", func(t *testing.T) {
		dir := t.TempDir()
		m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

		ok, err := m.Exists("00000000")
		if err != nil || ok {
			t.Fatalf("Exists() on empty DB = (%v, %v), want (false, nil)", ok, err)
		}

		var createdIDs []string
		for _, val := range []string{"a", "b", "c"} {
			in := makeTestStruct("u1", "c1", "g1", val)
			created, cErr := m.New(&in)
			if cErr != nil {
				t.Fatalf("New(%s) failed: %v", val, cErr)
			}

			createdIDs = append(createdIDs, created.ID)
		}

		ok, err = m.Exists(createdIDs[1])
		if err != nil || !ok {
			t.Fatalf("Exists(%q) = (%v, %v), want (true, nil)", createdIDs[1], ok, err)
		}

		// Break stops early and returns nil.
		var visited []string
		if err = m.ForEachID(func(id string) error {
			visited = append(visited, id)
			if len(visited) == 2 {
				return Break
			}

			return nil
		}, nil); err != nil {
			t.Fatalf("ForEachID(Break) failed: %v", err)
		}

		if !reflect.DeepEqual(visited, createdIDs[:2]) {
			t.Fatalf("ForEachID(Break) visited = %v, want %v", visited, createdIDs[:2])
		}

		// Cancelled context returns context error.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err = m.ReadTransaction(ctx, func(txn *Transaction[*testStruct]) error {
			return txn.ForEachID(func(id string) error {
				return nil
			}, nil)
		})
		if !stderrors.Is(err, context.Canceled) {
			t.Fatalf("ForEachID(cancelled) error = %v, want context.Canceled", err)
		}

		if _, err = m.Delete(createdIDs[1]); err != nil {
			t.Fatalf("Delete(%q) failed: %v", createdIDs[1], err)
		}

		ok, err = m.Exists(createdIDs[1])
		if err != nil || ok {
			t.Fatalf("Exists(%q) after Delete = (%v, %v), want (false, nil)", createdIDs[1], ok, err)
		}
	})

	t.Run("IsMirror rejects all writes", func(t *testing.T) {
		dir := t.TempDir()
		opts := MakeOpts("mirror", dir)
		opts.IsMirror = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		type testcase struct {
			name string
			call func() error
		}

		var tests = []testcase{
			{
				name: "New",
				call: func() error {
					in := makeTestStruct("u1", "c1", "g1", "v")
					_, err := m.New(&in)
					return err
				},
			},
			{
				name: "Put",
				call: func() error {
					in := makeTestStruct("u1", "c1", "g1", "v")
					_, err := m.Put("id-1", &in)
					return err
				},
			},
			{
				name: "Update",
				call: func() error {
					_, err := m.Update("id-1", func(v *testStruct) error { return nil })
					return err
				},
			},
			{
				name: "Delete",
				call: func() error {
					_, err := m.Delete("id-1")
					return err
				},
			},
			{
				name: "Transaction",
				call: func() error {
					return m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error { return nil })
				},
			},
			{
				name: "Batch",
				call: func() error {
					return m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error { return nil })
				},
			},
			{
				name: "Snapshot",
				call: func() error {
					return m.Snapshot(context.Background())
				},
			},
			{
				name: "Reindex",
				call: func() error {
					return m.Reindex(context.Background())
				},
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				if err := tt.call(); !stderrors.Is(err, ErrMirrorCannotPerformWriteActions) {
					t.Fatalf("%s() error = %v, want ErrMirrorCannotPerformWriteActions", tt.name, err)
				}
			})
		}

		// Read operations remain functional on a mirror.
		if ok, err := m.Exists("id-1"); err != nil || ok {
			t.Fatalf("mirror Exists() = (%v, %v), want (false, nil)", ok, err)
		}
	})
}

func Test_Core_dumpHistory_PreservesHighestIndex(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("historytest", dir)
	m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	firstIn := makeTestStruct("u1", "c1", "g1", "auto-0")
	first, err := m.New(&firstIn)
	if err != nil {
		_ = m.Close()
		t.Fatalf("New() failed: %v", err)
	}

	if first.ID != "00000000" {
		_ = m.Close()
		t.Fatalf("first.ID = %q, want %q", first.ID, "00000000")
	}

	putFive := makeTestStruct("u2", "c2", "g2", "put-5")
	if _, err = m.Put("00000005", &putFive); err != nil {
		_ = m.Close()
		t.Fatalf("Put(00000005) failed: %v", err)
	}

	putTwo := makeTestStruct("u3", "c3", "g3", "put-2")
	if _, err = m.Put("00000002", &putTwo); err != nil {
		_ = m.Close()
		t.Fatalf("Put(00000002) failed: %v", err)
	}

	putCustom := makeTestStruct("u4", "c4", "g4", "custom")
	if _, err = m.Put("custom-key", &putCustom); err != nil {
		_ = m.Close()
		t.Fatalf("Put(custom-key) failed: %v", err)
	}

	if err = m.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	// Remove history file so reopening triggers buildHistory -> dumpHistory.
	kirPath := filepath.Join(dir, opts.FullName()+".kir")
	if err = os.Remove(kirPath); err != nil {
		t.Fatalf("Remove(%q) failed: %v", kirPath, err)
	}

	reopened := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	nextIn := makeTestStruct("u5", "c5", "g5", "after-dump")
	next, err := reopened.New(&nextIn)
	if err != nil {
		t.Fatalf("New() after dumpHistory failed: %v", err)
	}

	if next.ID != "00000006" {
		t.Fatalf("next.ID = %q, want %q", next.ID, "00000006")
	}

	gotCustom, err := reopened.Get("custom-key")
	if err != nil || gotCustom.Value != "custom" {
		t.Fatalf("Get(custom-key) = (%+v, %v), want Value=custom", gotCustom, err)
	}
}

func Test_Core_processBlock_TypeDeleteReplayRemovesRelationships(t *testing.T) {
	sourceDir := t.TempDir()
	dbDir1 := t.TempDir()

	src1, err := kiroku.NewIOSource(sourceDir)
	if err != nil {
		t.Fatalf("NewIOSource(1) failed: %v", err)
	}

	opts1 := MakeOpts("replaytest", dbDir1)
	opts1.Source = src1
	m1, err := New[*testStruct](opts1, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New(1) failed: %v", err)
	}

	inA := makeTestStruct("user_shared", "c1", "group_deleted", "entry-A")
	entryA, err := m1.New(&inA)
	if err != nil {
		_ = m1.Close()
		t.Fatalf("New(A) failed: %v", err)
	}

	inB := makeTestStruct("user_shared", "c2", "group_kept", "entry-B")
	entryB, err := m1.New(&inB)
	if err != nil {
		_ = m1.Close()
		t.Fatalf("New(B) failed: %v", err)
	}

	if _, err = m1.Delete(entryA.ID); err != nil {
		_ = m1.Close()
		t.Fatalf("Delete(A) failed: %v", err)
	}

	if err = m1.Close(); err != nil {
		t.Fatalf("Close(1) failed: %v", err)
	}

	// Replay from sourceDir into a fresh DB directory.
	dbDir2 := t.TempDir()
	src2, err := kiroku.NewIOSource(sourceDir)
	if err != nil {
		t.Fatalf("NewIOSource(2) failed: %v", err)
	}

	opts2 := MakeOpts("replaytest", dbDir2)
	opts2.Source = src2
	m2 := newTestDB(t, opts2, "users", "contacts", "groups", "tags")

	if exists, exErr := m2.Exists(entryA.ID); exErr != nil || exists {
		t.Fatalf("Exists(entryA) after replay = (%v, %v), want (false, nil)", exists, exErr)
	}

	if _, gErr := m2.Get(entryA.ID); !stderrors.Is(gErr, ErrEntryNotFound) {
		t.Fatalf("Get(entryA) after replay error = %v, want ErrEntryNotFound", gErr)
	}

	sharedIDs, _, err := m2.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "user_shared")))
	if err != nil {
		t.Fatalf("GetFilteredIDs(user_shared) failed: %v", err)
	}

	if !reflect.DeepEqual(sharedIDs, []string{entryB.ID}) {
		t.Fatalf("GetFilteredIDs(user_shared) after replay = %v, want [%s]", sharedIDs, entryB.ID)
	}

	deletedGroupIDs, _, err := m2.GetFilteredIDs(NewFilteringOpts(filters.Match("groups", "group_deleted")))
	if err != nil {
		t.Fatalf("GetFilteredIDs(group_deleted) failed: %v", err)
	}

	if len(deletedGroupIDs) != 0 {
		t.Fatalf("GetFilteredIDs(group_deleted) after replay = %v, want empty", deletedGroupIDs)
	}
}
