package mojura

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mojura/backend"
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
		if !errors.Is(err, ErrInvalidNumberOfRelationships) {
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
		if !errors.Is(err, ErrInvalidNumberOfRelationships) {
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

	if err := m.Close(); !errors.Is(err, ErrIsClosed) {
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
			if err := tt.call(); !errors.Is(err, ErrIsClosed) {
				t.Fatalf("%s() after Close() error = %v, want ErrIsClosed", tt.name, err)
			}
		})
	}
}

func Test_Core_GetFirst_GetLast_NilOpts(t *testing.T) {
	dir := t.TempDir()
	m := newTestDB(t, MakeOpts("test", dir), "users", "contacts", "groups", "tags")

	if _, err := m.GetFirst(nil); !errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("GetFirst(nil) on empty DB error = %v, want ErrEntryNotFound", err)
	}

	if _, err := m.GetLast(nil); !errors.Is(err, ErrEntryNotFound) {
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

	if _, err := m.Delete(""); !errors.Is(err, ErrEmptyEntryID) {
		t.Fatalf("Delete(\"\") error = %v, want ErrEmptyEntryID", err)
	}

	if _, err := m.Delete("missing-id"); !errors.Is(err, ErrEntryNotFound) {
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

			if _, newErr := txn.New(invalid); !errors.Is(newErr, ErrInvalidNumberOfRelationships) {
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

		callbackErr := errors.New("abort update")
		if _, err = m.Update(created.ID, func(v *testStruct) error {
			v.Value = "mutated"
			v.UserID = "u2"
			return callbackErr
		}); !errors.Is(err, callbackErr) {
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
	if !errors.Is(err, ErrInvalidNumberOfRelationships) {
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
		if !errors.Is(err, context.Canceled) {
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
				if err := tt.call(); !errors.Is(err, ErrMirrorCannotPerformWriteActions) {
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

	if _, gErr := m2.Get(entryA.ID); !errors.Is(gErr, ErrEntryNotFound) {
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

type failingEncoder struct {
	encodeErr error
	decodeErr error
	newEnc    NewEncoderFunc
	newDec    NewDecoderFunc
}

func (f *failingEncoder) NewEncoder(w io.Writer) (enc Encoder) {
	return failingStreamEncoder{err: f.encodeErr, inner: f.newEnc(w)}
}

func (f *failingEncoder) NewDecoder(r io.Reader) (dec Decoder) {
	return failingStreamDecoder{err: f.decodeErr, inner: f.newDec(r)}
}

type failingStreamEncoder struct {
	err   error
	inner Encoder
}

func (f failingStreamEncoder) Encode(v any) (err error) {
	if f.err != nil {
		return f.err
	}

	return f.inner.Encode(v)
}

type failingStreamDecoder struct {
	err   error
	inner Decoder
}

func (f failingStreamDecoder) Decode(v any) (err error) {
	if f.err != nil {
		return f.err
	}

	return f.inner.Decode(v)
}

type failingBlockWriter struct {
	err error
}

func (f *failingBlockWriter) Write([]byte) (err error) {
	return f.err
}

func (f *failingBlockWriter) Meta() (meta kiroku.Meta) {
	return meta
}

type mockCloser struct {
	err    error
	closed bool
}

func (m *mockCloser) Close() (err error) {
	m.closed = true
	return m.err
}

type failingKirokuSource struct {
	err error
}

func (s *failingKirokuSource) Export(context.Context, string, string, io.Reader) (string, error) {
	return "", s.err
}

func (s *failingKirokuSource) Import(context.Context, string, string, io.Writer) error {
	return s.err
}

func (s *failingKirokuSource) Get(context.Context, string, string, func(io.Reader) error) error {
	return s.err
}

func (s *failingKirokuSource) GetNext(context.Context, string, string) (string, error) {
	return "", s.err
}

func (s *failingKirokuSource) GetNextList(context.Context, string, string, int64) ([]string, error) {
	return nil, s.err
}

func (s *failingKirokuSource) GetInfo(context.Context, string, string) (kiroku.Info, error) {
	return kiroku.Info{}, s.err
}

type mockBackendInitializer struct {
	db  backend.Backend
	err error
}

func (i *mockBackendInitializer) New(string) (db backend.Backend, err error) {
	if i.err != nil {
		return nil, i.err
	}

	return i.db, nil
}

type mockBackend struct {
	txn      backend.Transaction
	txnErr   error
	readErr  error
	closeErr error
	closed   bool
}

func (b *mockBackend) Transaction(fn func(backend.Transaction) error) (err error) {
	if b.txnErr != nil {
		return b.txnErr
	}

	return fn(b.txn)
}

func (b *mockBackend) ReadTransaction(fn func(backend.Transaction) error) (err error) {
	if b.readErr != nil {
		return b.readErr
	}

	return fn(b.txn)
}

func (b *mockBackend) Close() (err error) {
	b.closed = true
	return b.closeErr
}

type mockBackendTxn struct {
	buckets           map[string]backend.Bucket
	getOrCreateErrors map[string]error
	deleteErrors      map[string]error
}

func (t *mockBackendTxn) GetBucket(key []byte) (bkt backend.Bucket) {
	if t.buckets == nil {
		return nil
	}

	return t.buckets[string(key)]
}

func (t *mockBackendTxn) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	if err = t.getOrCreateErrors[string(key)]; err != nil {
		return nil, err
	}

	if bkt = t.buckets[string(key)]; bkt != nil {
		return bkt, nil
	}

	return &mockBackendBucket{}, nil
}

func (t *mockBackendTxn) DeleteBucket(key []byte) (err error) {
	if err = t.deleteErrors[string(key)]; err != nil {
		return err
	}

	delete(t.buckets, string(key))
	return nil
}

type mockBackendBucket struct {
	data              map[string][]byte
	subBuckets        map[string]backend.Bucket
	getOrCreateErrors map[string]error
	deleteBucketErr   error
	putErr            error
	deleteErr         error
	forEachErr        error
}

func (b *mockBackendBucket) GetBucket(key []byte) (bkt backend.Bucket) {
	if b.subBuckets == nil {
		return nil
	}

	return b.subBuckets[string(key)]
}

func (b *mockBackendBucket) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	if err = b.getOrCreateErrors[string(key)]; err != nil {
		return nil, err
	}

	if bkt = b.subBuckets[string(key)]; bkt != nil {
		return bkt, nil
	}

	return &mockBackendBucket{}, nil
}

func (b *mockBackendBucket) DeleteBucket(key []byte) (err error) {
	if b.deleteBucketErr != nil {
		return b.deleteBucketErr
	}

	delete(b.subBuckets, string(key))
	return nil
}

func (b *mockBackendBucket) Get(key []byte) (value []byte) {
	if b.data == nil {
		return nil
	}

	return b.data[string(key)]
}

func (b *mockBackendBucket) Put(key, value []byte) (err error) {
	if b.putErr != nil {
		return b.putErr
	}

	if b.data == nil {
		b.data = make(map[string][]byte)
	}

	b.data[string(key)] = append([]byte(nil), value...)
	return nil
}

func (b *mockBackendBucket) Delete(key []byte) (err error) {
	if b.deleteErr != nil {
		return b.deleteErr
	}

	delete(b.data, string(key))
	return nil
}

func (b *mockBackendBucket) Cursor() (cur backend.Cursor) {
	return &mockBackendCursor{}
}

func (b *mockBackendBucket) ForEach(fn func(key, value []byte) error) (err error) {
	if b.forEachErr != nil {
		return b.forEachErr
	}

	for k, v := range b.data {
		if err = fn([]byte(k), v); err != nil {
			return err
		}
	}

	return nil
}

type mockBackendCursor struct{}

func (c *mockBackendCursor) Seek([]byte) ([]byte, []byte) { return nil, nil }
func (c *mockBackendCursor) First() ([]byte, []byte)      { return nil, nil }
func (c *mockBackendCursor) Next() ([]byte, []byte)       { return nil, nil }
func (c *mockBackendCursor) Prev() ([]byte, []byte)       { return nil, nil }
func (c *mockBackendCursor) Last() ([]byte, []byte)       { return nil, nil }

func Test_Core_ClosedMirror_AllOpsReturnErrIsClosed(t *testing.T) {
	var (
		dir  = t.TempDir()
		opts = MakeOpts("closed-mirror", dir)
	)

	opts.IsMirror = true
	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	if err := m.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	type testcase struct {
		name string
		call func() error
	}

	var tests = []testcase{
		{
			name: "New",
			call: func() error {
				in := makeTestStruct("u1", "c1", "g1", "v1")
				_, err := m.New(&in)
				return err
			},
		},
		{
			name: "Put",
			call: func() error {
				in := makeTestStruct("u1", "c1", "g1", "v1")
				_, err := m.Put("id-1", &in)
				return err
			},
		},
		{
			name: "Update",
			call: func() error {
				_, err := m.Update("id-1", func(*testStruct) error { return nil })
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
			name: "Batch",
			call: func() error {
				return m.Batch(context.Background(), func(*Transaction[*testStruct]) error { return nil })
			},
		},
		{
			name: "Transaction",
			call: func() error {
				return m.Transaction(context.Background(), func(*Transaction[*testStruct]) error { return nil })
			},
		},
		{
			name: "ReadTransaction",
			call: func() error {
				return m.ReadTransaction(context.Background(), func(*Transaction[*testStruct]) error { return nil })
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
		{
			name: "Exists",
			call: func() error {
				_, err := m.Exists("id-1")
				return err
			},
		},
		{
			name: "Get",
			call: func() error {
				_, err := m.Get("id-1")
				return err
			},
		},
		{
			name: "GetFiltered",
			call: func() error {
				_, _, err := m.GetFiltered(nil)
				return err
			},
		},
		{
			name: "GetFilteredIDs",
			call: func() error {
				_, _, err := m.GetFilteredIDs(nil)
				return err
			},
		},
		{
			name: "AppendFiltered",
			call: func() error {
				_, _, err := m.AppendFiltered(nil, nil)
				return err
			},
		},
		{
			name: "AppendFilteredIDs",
			call: func() error {
				_, _, err := m.AppendFilteredIDs(nil, nil)
				return err
			},
		},
		{
			name: "GetFirst",
			call: func() error {
				_, err := m.GetFirst(nil)
				return err
			},
		},
		{
			name: "GetLast",
			call: func() error {
				_, err := m.GetLast(nil)
				return err
			},
		},
		{
			name: "ForEach",
			call: func() error {
				return m.ForEach(func(string, *testStruct) error { return nil }, nil)
			},
		},
		{
			name: "ForEachID",
			call: func() error {
				return m.ForEachID(func(string) error { return nil }, nil)
			},
		},
		{
			name: "Cursor",
			call: func() error {
				return m.Cursor(func(Cursor[*testStruct]) error { return nil })
			},
		},
		{
			name: "Close",
			call: func() error {
				return m.Close()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.call(); !errors.Is(err, ErrIsClosed) {
				t.Fatalf("%s() on closed mirror error = %v, want ErrIsClosed", tt.name, err)
			}
		})
	}
}

func Test_Core_New_BackendAndKirokuFailures(t *testing.T) {
	t.Run("initializer and initBuckets errors with cleanup", func(t *testing.T) {
		var (
			initErr      = errors.New("open backend failed")
			txnErr       = errors.New("txn failed")
			entriesErr   = errors.New("entries bucket failed")
			lookupsErr   = errors.New("lookups bucket failed")
			metaErr      = errors.New("meta bucket failed")
			relsErr      = errors.New("relationships bucket failed")
			relChildErr  = errors.New("relationship child bucket failed")
			closeErr     = errors.New("db close failed")
			initFailOpts = MakeOpts("initfail", t.TempDir())
		)

		initFailOpts.Initializer = &mockBackendInitializer{err: initErr}
		if m, err := New[*testStruct](initFailOpts, "users", "contacts", "groups", "tags"); !errors.Is(err, initErr) || m != nil {
			t.Fatalf("New(initErr) = (%v, %v), want (nil, initErr)", m, err)
		}

		type bucketCase struct {
			name    string
			backend *mockBackend
			wantErr error
		}

		var bucketCases = []bucketCase{
			{
				name:    "backend Transaction failure and db Close error joined",
				backend: &mockBackend{txnErr: txnErr, closeErr: closeErr},
				wantErr: txnErr,
			},
			{
				name: "entries bucket failure",
				backend: &mockBackend{
					txn: &mockBackendTxn{
						buckets:           map[string]backend.Bucket{},
						getOrCreateErrors: map[string]error{"entries": entriesErr},
					},
				},
				wantErr: entriesErr,
			},
			{
				name: "lookups bucket failure",
				backend: &mockBackend{
					txn: &mockBackendTxn{
						buckets:           map[string]backend.Bucket{},
						getOrCreateErrors: map[string]error{"lookups": lookupsErr},
					},
				},
				wantErr: lookupsErr,
			},
			{
				name: "meta bucket failure",
				backend: &mockBackend{
					txn: &mockBackendTxn{
						buckets:           map[string]backend.Bucket{},
						getOrCreateErrors: map[string]error{"meta": metaErr},
					},
				},
				wantErr: metaErr,
			},
			{
				name: "relationships root bucket failure",
				backend: &mockBackend{
					txn: &mockBackendTxn{
						buckets:           map[string]backend.Bucket{},
						getOrCreateErrors: map[string]error{"relationships": relsErr},
					},
				},
				wantErr: relsErr,
			},
			{
				name: "relationship child bucket failure",
				backend: &mockBackend{
					txn: &mockBackendTxn{
						buckets: map[string]backend.Bucket{
							"relationships": &mockBackendBucket{
								getOrCreateErrors: map[string]error{"contacts": relChildErr},
							},
						},
					},
				},
				wantErr: relChildErr,
			},
		}

		for _, tt := range bucketCases {
			t.Run(tt.name, func(t *testing.T) {
				opts := MakeOpts("test", t.TempDir())
				opts.Initializer = &mockBackendInitializer{db: tt.backend}
				m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("New() error = %v, want %v", err, tt.wantErr)
				}

				if m != nil {
					t.Fatalf("New() returned non-nil *Mojura on failure")
				}

				if !tt.backend.closed {
					t.Fatal("expected mock backend to be closed by cleanup")
				}

				if tt.backend.closeErr != nil && !errors.Is(err, tt.backend.closeErr) {
					t.Fatalf("New() error = %v, want joined closeErr %v", err, tt.backend.closeErr)
				}
			})
		}
	})

	t.Run("one-shot consumer failure triggers OnError and cleanup", func(t *testing.T) {
		var (
			srcErr = errors.New("source unavailable")
			opts   = MakeOpts("oneshot", t.TempDir())
		)

		opts.Source = &failingKirokuSource{err: srcErr}
		m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
		if err == nil || !strings.Contains(err.Error(), "error running one-shot consumer:") {
			if m != nil {
				_ = m.Close()
			}
			t.Fatalf("New(failing source) error = %v, want one-shot consumer error", err)
		}

		if !strings.Contains(err.Error(), srcErr.Error()) {
			t.Fatalf("New(failing source) error = %v, want substring %q", err, srcErr.Error())
		}
	})

	t.Run("default OnLog OnError and closeResources branches", func(t *testing.T) {
		var (
			cErr  = errors.New("closer error")
			dbErr = errors.New("db error")
			opts  = MakeOpts("callbacks", t.TempDir())
			mc    = &mockCloser{err: cErr}
			mb    = &mockBackend{closeErr: dbErr}
		)

		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")
		m.opts.OnLog("default log test")
		m.opts.OnError(nil)
		m.opts.OnError(errors.New("default error test"))

		var (
			pCloseTest Mojura[*testStruct]
			err        error
		)

		pCloseTest.p, err = kiroku.NewProducer(MakeOpts("prod", t.TempDir()).Options, nil)
		if err != nil {
			t.Fatalf("NewProducer() failed: %v", err)
		}

		pCloseTest.db = mb
		if err = pCloseTest.closeResources(); !errors.Is(err, dbErr) {
			t.Fatalf("closeResources(p) error = %v, want %v", err, dbErr)
		}

		if !mb.closed {
			t.Fatal("expected mockBackend to be closed")
		}

		var cCloseTest Mojura[*testStruct]
		cCloseTest.c = mc
		cCloseTest.db = &mockBackend{closeErr: dbErr}
		err = cCloseTest.closeResources()
		if !errors.Is(err, cErr) || !errors.Is(err, dbErr) {
			t.Fatalf("closeResources(c) error = %v, want joined %v and %v", err, cErr, dbErr)
		}

		if !mc.closed {
			t.Fatal("expected mockCloser to be closed")
		}
	})

	t.Run("buildHistory and dumpHistory error paths", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("bh", t.TempDir()), "users", "contacts", "groups", "tags")
		in := makeTestStruct("u1", "c1", "g1", "val")
		if _, err := m.New(&in); err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		// dumpHistory with missing entries bucket.
		txn := makeTransaction(context.Background(), m, &mockBackendTxn{buckets: map[string]backend.Bucket{}}, nil)
		if _, err := m.dumpHistory(&txn); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("dumpHistory(missing entries) error = %v, want ErrNotInitialized", err)
		}

		if _, err := m.hasEntries(&txn); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("hasEntries(missing entries) error = %v, want ErrNotInitialized", err)
		}

		// dumpHistory with cancelled context during cursor iteration.
		cancelledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := m.ReadTransaction(cancelledCtx, func(rtxn *Transaction[*testStruct]) error {
			_, err := m.dumpHistory(rtxn)
			return err
		}); !errors.Is(err, context.Canceled) {
			t.Fatalf("dumpHistory(cancelled) error = %v, want context.Canceled", err)
		}

		// Close kiroku producer so m.p.Meta() and m.p.Transaction() fail in buildHistory/dumpHistory.
		if err := m.p.Close(); err != nil {
			t.Fatalf("p.Close() failed: %v", err)
		}

		// Prevent Close() from double-closing m.p during cleanup.
		m.c = nil

		if err := m.buildHistory(); err == nil || !strings.Contains(err.Error(), "error getting kiroku meta:") {
			t.Fatalf("buildHistory(closed producer) error = %v, want meta error", err)
		}

		if err := m.ReadTransaction(context.Background(), func(rtxn *Transaction[*testStruct]) error {
			_, err := m.dumpHistory(rtxn)
			return err
		}); err == nil {
			t.Fatal("dumpHistory(closed producer) succeeded unexpectedly")
		}

		// buildHistory when hasEntries fails (missing entries bucket).
		dir2 := t.TempDir()
		opts2 := MakeOpts("bh2", dir2)
		mb := &mockBackend{
			txn: &mockBackendTxn{buckets: map[string]backend.Bucket{}},
		}
		prod2, err := kiroku.NewProducer(opts2.Options, nil)
		if err != nil {
			t.Fatalf("NewProducer(2) failed: %v", err)
		}
		defer func() { _ = prod2.Close() }()

		m2 := &Mojura[*testStruct]{
			db:   mb,
			p:    prod2,
			opts: &opts2,
			out:  NewLogger(),
		}
		if err = m2.buildHistory(); err == nil || !strings.Contains(err.Error(), "error checking entries:") {
			t.Fatalf("buildHistory(missing entries) error = %v, want error checking entries", err)
		}

		// buildHistory when dumpHistory fails inside importTransaction.
		entriesBkt := &mockBackendBucket{
			data: map[string][]byte{"00000000": []byte("{}")},
		}
		m2.db = &mockBackend{
			txn: &mockBackendTxn{
				buckets: map[string]backend.Bucket{
					"entries": entriesBkt,
					"meta":    &mockBackendBucket{},
				},
			},
		}
		// Ensure hasEntries returns true while dumpHistory fails on closed producer.
		if err = prod2.Close(); err != nil {
			t.Fatalf("prod2.Close() failed: %v", err)
		}

		// Reopen fresh producer to get Meta() LastProcessedTimestamp == 0, then close inside ReadTransaction is tricky;
		// instead test dumpHistory failure directly via a backend whose entries bucket has an entry and closed producer
		// only if Meta() succeeds. We can test dumpHistory write error directly above, and buildHistory error via ReadTransaction fail:
		mbReadFail := &mockBackend{readErr: errors.New("read failed")}
		prod3, err := kiroku.NewProducer(MakeOpts("bh3", t.TempDir()).Options, nil)
		if err != nil {
			t.Fatalf("NewProducer(3) failed: %v", err)
		}
		defer func() { _ = prod3.Close() }()

		m3 := &Mojura[*testStruct]{
			db:   mbReadFail,
			p:    prod3,
			opts: &opts2,
			out:  NewLogger(),
		}
		if err = m3.buildHistory(); err == nil || !strings.Contains(err.Error(), "error checking entries:") {
			t.Fatalf("buildHistory(readErr) error = %v, want error checking entries", err)
		}
	})
}

func Test_Core_Cursor_ErrorsAndBreak(t *testing.T) {
	m := newTestDB(t, MakeOpts("cursor", t.TempDir()), "users", "contacts", "groups", "tags")

	in := makeTestStruct("u1", "c1", "g1", "one")
	if _, err := m.New(&in); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	customErr := errors.New("cursor callback failed")

	type testcase struct {
		name    string
		filters []Filter
		fn      func(Cursor[*testStruct]) error
		wantErr error
	}

	var tests = []testcase{
		{
			name:    "invalid relationship filter returns ErrRelationshipNotFound",
			filters: []Filter{filters.Match("nonexistent", "x")},
			fn: func(Cursor[*testStruct]) error {
				t.Fatal("callback should not run when cursor creation fails")
				return nil
			},
			wantErr: ErrRelationshipNotFound,
		},
		{
			name: "Break inside callback returns nil",
			fn: func(c Cursor[*testStruct]) error {
				_, err := c.First()
				if err != nil {
					return err
				}

				return Break
			},
			wantErr: nil,
		},
		{
			name: "custom error inside callback propagates",
			fn: func(Cursor[*testStruct]) error {
				return customErr
			},
			wantErr: customErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := m.Cursor(tt.fn, tt.filters...)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Cursor() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func Test_Core_RunTransaction_And_Snapshot_EdgeCases(t *testing.T) {
	t.Run("runTransaction cancels after callback returns nil and rolls back", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("runtxn", t.TempDir()), "users", "contacts", "groups", "tags")

		ctx, cancel := context.WithCancel(context.Background())
		err := m.Transaction(ctx, func(txn *Transaction[*testStruct]) error {
			in := makeTestStruct("u1", "c1", "g1", "should-rollback")
			if _, putErr := txn.Put("k1", &in); putErr != nil {
				return putErr
			}

			cancel()
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Transaction() with cancel inside fn error = %v, want context.Canceled", err)
		}

		if ok, exErr := m.Exists("k1"); exErr != nil || ok {
			t.Fatalf("Exists(k1) after post-fn cancellation = (%v, %v), want (false, nil)", ok, exErr)
		}
	})

	t.Run("runTransaction write fails on corrupt meta", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("badmeta", t.TempDir()), "users", "contacts", "groups", "tags")

		if err := m.db.Transaction(func(btxn backend.Transaction) error {
			return btxn.GetBucket(metaBktKey).Put([]byte("value"), []byte("{not-json"))
		}); err != nil {
			t.Fatalf("corrupting meta bucket failed: %v", err)
		}

		err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error {
			return nil
		})
		if err == nil || !strings.Contains(err.Error(), "error unmarshaling metadata:") {
			t.Fatalf("Transaction() with corrupt meta error = %v, want unmarshal metadata error", err)
		}
	})

	t.Run("copyEntries cancelled during iteration and closed producer", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("copy", t.TempDir()), "users", "contacts", "groups", "tags")
		for range 3 {
			in := makeTestStruct("u1", "c1", "g1", "v")
			if _, err := m.New(&in); err != nil {
				t.Fatalf("New() failed: %v", err)
			}
		}

		// Missing entries bucket in copyEntries.
		missingTxn := makeTransaction(context.Background(), m, &mockBackendTxn{buckets: map[string]backend.Bucket{}}, nil)
		if err := m.copyEntries(&missingTxn); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("copyEntries(missing entries) error = %v, want ErrNotInitialized", err)
		}

		// Cancel context mid-iteration inside copyEntries.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := m.db.ReadTransaction(func(btxn backend.Transaction) error {
			txn := makeTransaction(ctx, m, btxn, nil)
			defer txn.teardown()
			return m.copyEntries(&txn)
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("copyEntries(cancelled) error = %v, want context.Canceled", err)
		}
	})

	t.Run("purge and reindex backend error paths", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("purge-reindex", t.TempDir()), "users", "contacts", "groups", "tags")

		delErr := errors.New("delete bucket failed")
		badPurgeTxn := &mockBackendTxn{
			buckets:      map[string]backend.Bucket{},
			deleteErrors: map[string]error{"entries": delErr},
		}
		if err := m.purge(badPurgeTxn); !errors.Is(err, delErr) {
			t.Fatalf("purge(delete error) = %v, want %v", err, delErr)
		}

		// reindex DeleteBucket(relationships) error.
		badDelRelTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets:      map[string]backend.Bucket{},
			deleteErrors: map[string]error{"relationships": delErr},
		}, nil)
		if err := m.reindex(&badDelRelTxn); !errors.Is(err, delErr) {
			t.Fatalf("reindex(delete relationships) = %v, want %v", err, delErr)
		}

		// reindex initRelationshipsBuckets error.
		initRelErr := errors.New("create relationships failed")
		badInitRelTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets:           map[string]backend.Bucket{},
			getOrCreateErrors: map[string]error{"relationships": initRelErr},
		}, nil)
		if err := m.reindex(&badInitRelTxn); !errors.Is(err, initRelErr) {
			t.Fatalf("reindex(initRelationshipsBuckets) = %v, want %v", err, initRelErr)
		}
	})
}

func Test_Core_Transaction_CancelledContext(t *testing.T) {
	m := newTestDB(t, MakeOpts("txn-ctx", t.TempDir()), "users", "contacts", "groups", "tags")
	seed := makeTestStruct("u1", "c1", "g1", "seed")
	created, err := m.New(&seed)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	type testcase struct {
		name string
		call func(txn *Transaction[*testStruct]) error
	}

	var tests = []testcase{
		{
			name: "Get",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.Get(created.ID)
				return err
			},
		},
		{
			name: "Exists",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.Exists(created.ID)
				return err
			},
		},
		{
			name: "Put",
			call: func(txn *Transaction[*testStruct]) error {
				in := makeTestStruct("u2", "c2", "g2", "v2")
				_, err := txn.Put("id-x", &in)
				return err
			},
		},
		{
			name: "Update",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.Update(created.ID, func(*testStruct) error { return nil })
				return err
			},
		},
		{
			name: "Delete",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.Delete(created.ID)
				return err
			},
		},
		{
			name: "New",
			call: func(txn *Transaction[*testStruct]) error {
				in := makeTestStruct("u2", "c2", "g2", "v2")
				_, err := txn.New(&in)
				return err
			},
		},
		{
			name: "getRelationshipBucket",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.getRelationshipBucket([]byte("users"))
				return err
			},
		},
		{
			name: "getEntriesBucket",
			call: func(txn *Transaction[*testStruct]) error {
				_, err := txn.getEntriesBucket()
				return err
			},
		},
		{
			name: "insertEntryBytes",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.insertEntryBytes([]byte("id"), []byte("{}"))
			},
		},
		{
			name: "deleteEntry",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.deleteEntry([]byte(created.ID))
			},
		},
		{
			name: "setRelationships",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.setRelationships(Relationships{{"u1"}}, []byte(created.ID))
			},
		},
		{
			name: "setRelationship",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.setRelationship([]byte("users"), []byte("u1"), []byte(created.ID))
			},
		},
		{
			name: "unsetRelationships",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.unsetRelationships(Relationships{{"u1"}}, []byte(created.ID))
			},
		},
		{
			name: "unsetRelationship",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.unsetRelationship([]byte("users"), []byte("u1"), []byte(created.ID))
			},
		},
		{
			name: "updateRelationships",
			call: func(txn *Transaction[*testStruct]) error {
				return txn.updateRelationships([]byte(created.ID), nil, Relationships{{"u1"}})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := m.db.ReadTransaction(func(btxn backend.Transaction) error {
				txn := makeTransaction(ctx, m, btxn, nil)
				defer txn.teardown()
				return tt.call(&txn)
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Transaction.%s(cancelled) error = %v, want context.Canceled", tt.name, err)
			}
		})
	}
}

func Test_Core_Transaction_ErrorPaths(t *testing.T) {
	t.Run("edit marshal failure leaves relationship indexes intact", func(t *testing.T) {
		var (
			encodeErr = errors.New("encode failed")
			enc       = &failingEncoder{newEnc: defaultNewEncoder, newDec: defaultNewDecoder}
			opts      = MakeOpts("marshal-fail", t.TempDir())
		)

		opts.NewEncoder = enc.NewEncoder
		opts.NewDecoder = enc.NewDecoder
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		in := makeTestStruct("u_old", "c_old", "g_old", "initial")
		created, err := m.New(&in)
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		enc.encodeErr = encodeErr
		_, err = m.Update(created.ID, func(v *testStruct) error {
			v.UserID = "u_new"
			v.Value = "updated"
			return nil
		})
		if !errors.Is(err, encodeErr) {
			t.Fatalf("Update() error = %v, want %v", err, encodeErr)
		}

		enc.encodeErr = nil
		got, err := m.Get(created.ID)
		if err != nil || got.UserID != "u_old" || got.Value != "initial" {
			t.Fatalf("Get() after marshal fail = (%+v, %v), want UserID=u_old Value=initial", got, err)
		}

		oldIDs, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u_old")))
		if err != nil || !reflect.DeepEqual(oldIDs, []string{created.ID}) {
			t.Fatalf("GetFilteredIDs(u_old) = (%v, %v), want [%s]", oldIDs, err, created.ID)
		}

		newIDs, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u_new")))
		if err != nil || len(newIDs) != 0 {
			t.Fatalf("GetFilteredIDs(u_new) = (%v, %v), want empty", newIDs, err)
		}

		// Even if a caller handles an encode error inside a multi-op Transaction and returns nil,
		// relationship indexes must not have been mutated before encoding failed.
		enc.encodeErr = encodeErr
		if err = m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error {
			_, updateErr := txn.Update(created.ID, func(v *testStruct) error {
				v.UserID = "u_swallowed"
				v.Value = "swallowed"
				return nil
			})
			if !errors.Is(updateErr, encodeErr) {
				t.Fatalf("txn.Update() error = %v, want %v", updateErr, encodeErr)
			}

			return nil
		}); err != nil {
			t.Fatalf("Transaction() failed: %v", err)
		}

		enc.encodeErr = nil
		oldIDs, _, err = m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u_old")))
		if err != nil || !reflect.DeepEqual(oldIDs, []string{created.ID}) {
			t.Fatalf("GetFilteredIDs(u_old) after handled encode error = (%v, %v), want [%s]", oldIDs, err, created.ID)
		}

		swallowedIDs, _, err := m.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u_swallowed")))
		if err != nil || len(swallowedIDs) != 0 {
			t.Fatalf("GetFilteredIDs(u_swallowed) after handled encode error = (%v, %v), want empty", swallowedIDs, err)
		}
	})

	t.Run("edit empty entryID corrupt entry and insertEntryBytes failure", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("edit-errs", t.TempDir()), "users", "contacts", "groups", "tags")

		in := makeTestStruct("u1", "c1", "g1", "v1")
		if _, err := m.Put("", &in); !errors.Is(err, ErrEmptyEntryID) {
			t.Fatalf("Put(\"\") error = %v, want ErrEmptyEntryID", err)
		}

		if _, err := m.Update("", func(*testStruct) error { return nil }); !errors.Is(err, ErrEmptyEntryID) {
			t.Fatalf("Update(\"\") error = %v, want ErrEmptyEntryID", err)
		}

		// Corrupt stored entry bytes so edit/get fails unmarshal.
		if err := m.db.Transaction(func(btxn backend.Transaction) error {
			return btxn.GetBucket(entriesBktKey).Put([]byte("corrupt"), []byte("{bad-json"))
		}); err != nil {
			t.Fatalf("Put corrupt bytes failed: %v", err)
		}

		if _, err := m.Get("corrupt"); err == nil {
			t.Fatal("Get(corrupt) succeeded unexpectedly")
		}

		if _, err := m.Update("corrupt", func(*testStruct) error { return nil }); err == nil {
			t.Fatal("Update(corrupt) succeeded unexpectedly")
		}

		// Failing BlockWriter in insertEntryBytes via edit.
		bwErr := errors.New("blockwriter failed")
		entriesBkt := &mockBackendBucket{}
		relsBkt := &mockBackendBucket{
			subBuckets: map[string]backend.Bucket{
				"users":    &mockBackendBucket{},
				"contacts": &mockBackendBucket{},
				"groups":   &mockBackendBucket{},
				"tags":     &mockBackendBucket{},
			},
		}
		btxn := &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries":       entriesBkt,
				"relationships": relsBkt,
				"meta":          &mockBackendBucket{},
			},
		}
		txn := makeTransaction(context.Background(), m, btxn, &failingBlockWriter{err: bwErr})
		if _, err := txn.put([]byte("k1"), &in); !errors.Is(err, bwErr) {
			t.Fatalf("put with failing BlockWriter error = %v, want %v", err, bwErr)
		}

		// Bucket.Put error in insertEntryBytes.
		putErr := errors.New("bucket put failed")
		entriesBkt.putErr = putErr
		if err := txn.insertEntryBytes([]byte("k2"), []byte("{}")); !errors.Is(err, putErr) {
			t.Fatalf("insertEntryBytes(putErr) error = %v, want %v", err, putErr)
		}

		// Non-streaming edit error when updateRelationships fails.
		noRelTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{},
				"meta":    &mockBackendBucket{},
			},
		}, nil)
		if _, err := noRelTxn.put([]byte("k3"), &in); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("put with missing relationships bucket error = %v, want ErrNotInitialized", err)
		}
	})

	t.Run("ForEach ForEachID AppendFiltered AppendFilteredIDs nil opts and errors", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("foreach-errs", t.TempDir()), "users", "contacts", "groups", "tags")
		for _, v := range []string{"a", "b"} {
			in := makeTestStruct("u1", "c1", "g1", v)
			if _, err := m.New(&in); err != nil {
				t.Fatalf("New(%s) failed: %v", v, err)
			}
		}

		cbErr := errors.New("stop callback")
		if err := m.ForEach(func(string, *testStruct) error { return cbErr }, nil); !errors.Is(err, cbErr) {
			t.Fatalf("ForEach(cbErr) = %v, want %v", err, cbErr)
		}

		if err := m.ForEachID(func(string) error { return cbErr }, nil); !errors.Is(err, cbErr) {
			t.Fatalf("ForEachID(cbErr) = %v, want %v", err, cbErr)
		}

		badFilterOpts := NewFilteringOpts(filters.Match("nonexistent", "x"))
		if err := m.ForEach(func(string, *testStruct) error { return nil }, badFilterOpts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("ForEach(badFilter) = %v, want ErrRelationshipNotFound", err)
		}

		if err := m.ForEachID(func(string) error { return nil }, badFilterOpts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("ForEachID(badFilter) = %v, want ErrRelationshipNotFound", err)
		}

		if _, _, err := m.AppendFiltered(nil, badFilterOpts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("AppendFiltered(badFilter) = %v, want ErrRelationshipNotFound", err)
		}

		if _, _, err := m.AppendFilteredIDs(nil, badFilterOpts); !errors.Is(err, ErrRelationshipNotFound) {
			t.Fatalf("AppendFilteredIDs(badFilter) = %v, want ErrRelationshipNotFound", err)
		}

		gotVals, _, err := m.AppendFiltered(nil, nil)
		if err != nil || len(gotVals) != 2 {
			t.Fatalf("AppendFiltered(nil, nil) = (%d, %v), want (2, nil)", len(gotVals), err)
		}

		gotIDs, _, err := m.AppendFilteredIDs(nil, nil)
		if err != nil || len(gotIDs) != 2 {
			t.Fatalf("AppendFilteredIDs(nil, nil) = (%d, %v), want (2, nil)", len(gotIDs), err)
		}
	})

	t.Run("missing buckets and meta errors", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("buckets-meta", t.TempDir()), "users", "contacts", "groups", "tags")

		emptyTxn := makeTransaction(context.Background(), m, &mockBackendTxn{buckets: map[string]backend.Bucket{}}, nil)
		if _, err := emptyTxn.getRelationshipBucket([]byte("users")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("getRelationshipBucket(missing) = %v, want ErrNotInitialized", err)
		}

		if _, err := emptyTxn.getEntriesBucket(); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("getEntriesBucket(missing) = %v, want ErrNotInitialized", err)
		}

		if _, err := emptyTxn.get([]byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("get(missing entries bucket) = %v, want ErrNotInitialized", err)
		}

		if _, err := emptyTxn.getBytes([]byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("getBytes(missing) = %v, want ErrNotInitialized", err)
		}

		if _, err := emptyTxn.exists([]byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("exists(missing) = %v, want ErrNotInitialized", err)
		}

		if err := emptyTxn.insertEntryBytes([]byte("id"), []byte("{}")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("insertEntryBytes(missing) = %v, want ErrNotInitialized", err)
		}

		if err := emptyTxn.deleteEntry([]byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("deleteEntry(missing) = %v, want ErrNotInitialized", err)
		}

		if _, err := emptyTxn.getMetaBucket(); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("getMetaBucket(missing) = %v, want ErrNotInitialized", err)
		}

		if err := emptyTxn.loadMeta(); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("loadMeta(missing) = %v, want ErrNotInitialized", err)
		}

		emptyTxn.setIndex(1)
		if err := emptyTxn.saveMeta(); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("saveMeta(missing) = %v, want ErrNotInitialized", err)
		}

		putErr := errors.New("meta put failed")
		metaPutTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"meta": &mockBackendBucket{putErr: putErr},
			},
		}, nil)
		metaPutTxn.setIndex(2)
		if err := metaPutTxn.saveMeta(); !errors.Is(err, putErr) {
			t.Fatalf("saveMeta(putErr) = %v, want %v", err, putErr)
		}

		memDB := newCursorsMemTestDB(t)
		if err := memDB.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			relsBkt := txn.txn.GetBucket(relationshipsBktKey)
			if err = relsBkt.DeleteBucket([]byte("users")); err != nil {
				return err
			}

			if _, err = txn.getRelationshipBucket([]byte("users")); !errors.Is(err, ErrRelationshipNotFound) {
				t.Fatalf("getRelationshipBucket(deleted) = %v, want ErrRelationshipNotFound", err)
			}

			return nil
		}); err != nil {
			t.Fatalf("Transaction(deleted relationship bucket) failed: %v", err)
		}
	})

	t.Run("relationships and delete error paths", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("rel-errs", t.TempDir()), "k0", "k1", "k2", "k3")

		// setRelationships with too many relationships.
		emptyTxn := makeTransaction(context.Background(), m, &mockBackendTxn{buckets: map[string]backend.Bucket{}}, nil)
		if err := emptyTxn.setRelationships(Relationships{{"a"}, {"b"}, {"c"}, {"d"}, {"e"}}, []byte("id")); !errors.Is(err, ErrInvalidNumberOfRelationships) {
			t.Fatalf("setRelationships(too many) = %v, want ErrInvalidNumberOfRelationships", err)
		}

		// setRelationships with missing relationships bucket.
		if err := emptyTxn.setRelationships(Relationships{{"a"}}, []byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("setRelationships(missing bucket) = %v, want ErrNotInitialized", err)
		}

		// setRelationship GetOrCreateBucket error.
		createBktErr := errors.New("create rel id bucket failed")
		relErrTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"relationships": &mockBackendBucket{
					subBuckets: map[string]backend.Bucket{
						"k0": &mockBackendBucket{
							getOrCreateErrors: map[string]error{"v0": createBktErr},
						},
					},
				},
			},
		}, nil)
		if err := relErrTxn.setRelationship([]byte("k0"), []byte("v0"), []byte("id")); !errors.Is(err, createBktErr) {
			t.Fatalf("setRelationship(GetOrCreateBucket error) = %v, want %v", err, createBktErr)
		}

		// unsetRelationships breaks when stored entry has more relationships than m.relationships.
		if err := emptyTxn.unsetRelationships(Relationships{{}, {}, {}, {}, {"extra"}}, []byte("id")); err != nil {
			t.Fatalf("unsetRelationships(extra trailing empty slots) = %v, want nil", err)
		}

		// unsetRelationships error when a valid slot has non-empty ID and missing bucket.
		if err := emptyTxn.unsetRelationships(Relationships{{"v0"}}, []byte("id")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("unsetRelationships(missing bucket) = %v, want ErrNotInitialized", err)
		}

		// unsetRelationship with empty relationshipID returns nil.
		if err := emptyTxn.unsetRelationship([]byte("k0"), nil, []byte("id")); err != nil {
			t.Fatalf("unsetRelationship(empty relID) = %v, want nil", err)
		}

		// unsetRelationship when relationshipID sub-bucket is missing returns nil.
		noSubBktTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"relationships": &mockBackendBucket{
					subBuckets: map[string]backend.Bucket{
						"k0": &mockBackendBucket{},
					},
				},
			},
		}, nil)
		if err := noSubBktTxn.unsetRelationship([]byte("k0"), []byte("missing-val"), []byte("id")); err != nil {
			t.Fatalf("unsetRelationship(missing sub-bucket) = %v, want nil", err)
		}

		// unsetRelationship when bkt.Delete returns error.
		bktDelErr := errors.New("rel delete failed")
		delRelErrTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"relationships": &mockBackendBucket{
					subBuckets: map[string]backend.Bucket{
						"k0": &mockBackendBucket{
							subBuckets: map[string]backend.Bucket{
								"v0": &mockBackendBucket{deleteErr: bktDelErr},
							},
						},
					},
				},
			},
		}, nil)
		if err := delRelErrTxn.unsetRelationship([]byte("k0"), []byte("v0"), []byte("id")); !errors.Is(err, bktDelErr) {
			t.Fatalf("unsetRelationship(bkt.Delete error) = %v, want %v", err, bktDelErr)
		}

		// updateRelationships delta error and trailing unset error.
		if err := emptyTxn.updateRelationships([]byte("id"), nil, Relationships{{"v0"}}); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("updateRelationships(delta add error) = %v, want ErrNotInitialized", err)
		}

		if err := emptyTxn.updateRelationships([]byte("id"), Relationships{{"v0"}, {"v1"}}, Relationships{}); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("updateRelationships(trailing unset error) = %v, want ErrNotInitialized", err)
		}

		// delete() error paths: deleteEntry failure, unsetRelationships failure, aw.Delete failure.
		entryPayload, err := m.marshal(newTestStruct("u1", "c1", "g1", "del"))
		if err != nil {
			t.Fatalf("marshal failed: %v", err)
		}

		entryDelErr := errors.New("entry delete failed")
		delEntryFailTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{
					data:      map[string][]byte{"id1": entryPayload},
					deleteErr: entryDelErr,
				},
			},
		}, nopBW)
		if _, err = delEntryFailTxn.delete([]byte("id1")); !errors.Is(err, entryDelErr) {
			t.Fatalf("delete(deleteEntry error) = %v, want %v", err, entryDelErr)
		}

		// delete() unsetRelationships error.
		delUnsetFailTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{
					data: map[string][]byte{"id1": entryPayload},
				},
			},
		}, nopBW)
		if _, err = delUnsetFailTxn.delete([]byte("id1")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("delete(unsetRelationships error) = %v, want ErrNotInitialized", err)
		}

		// delete() aw.Delete failure.
		bwDelErr := errors.New("bw delete failed")
		delBWFailTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{
					data: map[string][]byte{"id1": entryPayload},
				},
				"relationships": &mockBackendBucket{
					subBuckets: map[string]backend.Bucket{
						"k0": &mockBackendBucket{},
						"k1": &mockBackendBucket{},
						"k2": &mockBackendBucket{},
						"k3": &mockBackendBucket{},
					},
				},
			},
		}, &failingBlockWriter{err: bwDelErr})
		if _, err = delBWFailTxn.delete([]byte("id1")); !errors.Is(err, bwDelErr) {
			t.Fatalf("delete(aw.Delete error) = %v, want %v", err, bwDelErr)
		}
	})
}

func Test_Core_Concurrent_Race(t *testing.T) {
	var (
		dir  = t.TempDir()
		opts = MakeOpts("concurrent-race", dir)
	)

	opts.MaxBatchCalls = 4
	opts.MaxBatchDuration = 2 * time.Millisecond

	m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	var seedIDs []string
	for range 4 {
		in := makeTestStruct("u_seed", "c_seed", "g_seed", "seed")
		created, cErr := m.New(&in)
		if cErr != nil {
			_ = m.Close()
			t.Fatalf("New(seed) failed: %v", cErr)
		}

		seedIDs = append(seedIDs, created.ID)
	}

	var (
		wg           sync.WaitGroup
		errCount     atomic.Int64
		wroteCount   atomic.Int64
		readCount    atomic.Int64
		batchCount   atomic.Int64
		getCount     atomic.Int64
		closeStarted atomic.Bool
	)

	// Concurrent writers via Transaction.
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 10 {
				if closeStarted.Load() {
					return
				}

				in := makeTestStruct("u_tx", "c_tx", "g_tx", "tx-val")
				err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error {
					created, cErr := txn.New(&in)
					if cErr != nil {
						return cErr
					}

					if i%2 == 0 {
						_, uErr := txn.Update(created.ID, func(v *testStruct) error {
							v.Value = "tx-updated"
							return nil
						})
						return uErr
					}

					return nil
				})
				switch {
				case err == nil:
					wroteCount.Add(1)
				case errors.Is(err, ErrIsClosed):
					return
				default:
					errCount.Add(1)
					t.Errorf("Transaction worker %d iter %d failed: %v", worker, i, err)
				}
			}
		}(g)
	}

	// Concurrent writers via Batch.
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 10 {
				if closeStarted.Load() {
					return
				}

				in := makeTestStruct("u_batch", "c_batch", "g_batch", "batch-val")
				err := m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
					_, cErr := txn.New(&in)
					return cErr
				})
				switch {
				case err == nil:
					batchCount.Add(1)
				case errors.Is(err, ErrIsClosed):
					return
				default:
					errCount.Add(1)
					t.Errorf("Batch worker %d iter %d failed: %v", worker, i, err)
				}
			}
		}(g)
	}

	// Concurrent readers via ReadTransaction.
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 15 {
				if closeStarted.Load() {
					return
				}

				err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
					if _, gErr := txn.Get(seedIDs[i%len(seedIDs)]); gErr != nil {
						return gErr
					}

					_, _, fErr := txn.GetFiltered(&FilteringOpts{Limit: 5})
					return fErr
				})
				switch {
				case err == nil:
					readCount.Add(1)
				case errors.Is(err, ErrIsClosed):
					return
				default:
					errCount.Add(1)
					t.Errorf("ReadTransaction worker %d iter %d failed: %v", worker, i, err)
				}
			}
		}(g)
	}

	// Concurrent point reads via Get.
	for g := range 4 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 15 {
				if closeStarted.Load() {
					return
				}

				_, err := m.Get(seedIDs[i%len(seedIDs)])
				switch {
				case err == nil:
					getCount.Add(1)
				case errors.Is(err, ErrIsClosed):
					return
				default:
					errCount.Add(1)
					t.Errorf("Get worker %d iter %d failed: %v", worker, i, err)
				}
			}
		}(g)
	}

	// Wait for active work, then exercise concurrent Close and post-close operations.
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("unexpected errors during concurrent DB work: %d", errCount.Load())
	}

	if wroteCount.Load() == 0 || batchCount.Load() == 0 || readCount.Load() == 0 || getCount.Load() == 0 {
		t.Fatalf("expected non-zero operations across all groups: wrote=%d batch=%d read=%d get=%d",
			wroteCount.Load(), batchCount.Load(), readCount.Load(), getCount.Load())
	}

	// Concurrent Close + late ReadTransaction/Transaction/Get/Batch callers.
	closeStarted.Store(true)
	var (
		closeWG    sync.WaitGroup
		closedWins atomic.Int64
	)

	for range 4 {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			if cErr := m.Close(); cErr == nil {
				closedWins.Add(1)
			} else if !errors.Is(cErr, ErrIsClosed) {
				t.Errorf("concurrent Close() error = %v, want nil or ErrIsClosed", cErr)
			}
		}()

		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			if rErr := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
				_, gErr := txn.Get(seedIDs[0])
				return gErr
			}); rErr != nil && !errors.Is(rErr, ErrIsClosed) {
				t.Errorf("concurrent late ReadTransaction error = %v, want nil or ErrIsClosed", rErr)
			}

			if tErr := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) error {
				return nil
			}); tErr != nil && !errors.Is(tErr, ErrIsClosed) {
				t.Errorf("concurrent late Transaction error = %v, want nil or ErrIsClosed", tErr)
			}

			if bErr := m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
				return nil
			}); bErr != nil && !errors.Is(bErr, ErrIsClosed) {
				t.Errorf("concurrent late Batch error = %v, want nil or ErrIsClosed", bErr)
			}

			if _, gErr := m.Get(seedIDs[0]); gErr != nil && !errors.Is(gErr, ErrIsClosed) {
				t.Errorf("concurrent late Get error = %v, want nil or ErrIsClosed", gErr)
			}
		}()
	}

	closeWG.Wait()

	if closedWins.Load() != 1 {
		t.Fatalf("concurrent Close() succeeded %d times, want 1", closedWins.Load())
	}
}

type splitReadWriteBackend struct {
	readDB   backend.Backend
	writeTxn backend.Transaction
}

func (b *splitReadWriteBackend) Transaction(fn func(backend.Transaction) error) (err error) {
	return fn(b.writeTxn)
}

func (b *splitReadWriteBackend) ReadTransaction(fn func(backend.Transaction) error) (err error) {
	return b.readDB.ReadTransaction(fn)
}

func (b *splitReadWriteBackend) Close() (err error) {
	return b.readDB.Close()
}

type cancelOnIterateBucket struct {
	backend.Bucket
	cancel context.CancelFunc
}

func (b *cancelOnIterateBucket) Cursor() (c backend.Cursor) {
	b.cancel()
	return b.Bucket.Cursor()
}

func (b *cancelOnIterateBucket) ForEach(fn func(key, value []byte) error) (err error) {
	b.cancel()
	return b.Bucket.ForEach(fn)
}

func Test_Mojura_HistoryAndCopyEntriesErrors(t *testing.T) {
	t.Run("dumpHistory and copyEntries canceled context", func(t *testing.T) {
		var (
			src *kiroku.IOSource
			m   *Mojura[*testStruct]
			err error
		)

		if src, err = kiroku.NewIOSource(t.TempDir()); err != nil {
			t.Fatalf("NewIOSource() failed: %v", err)
		}

		opts := MakeOpts("history-cancel", t.TempDir())
		opts.Source = src
		if m, err = New[*testStruct](opts, "users", "contacts", "groups", "tags"); err != nil {
			t.Fatalf("New() failed: %v", err)
		}
		t.Cleanup(func() {
			_ = m.Close()
		})

		entry := makeTestStruct("u1", "c1", "g1", "v1")
		if _, err = m.New(&entry); err != nil {
			t.Fatalf("New(entry) failed: %v", err)
		}

		err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			entriesBkt := txn.txn.GetBucket(entriesBktKey)

			dumpCtx, dumpCancel := context.WithCancel(context.Background())
			defer dumpCancel()
			dumpTxn := makeTransaction(dumpCtx, m, &mockBackendTxn{
				buckets: map[string]backend.Bucket{
					string(entriesBktKey): &cancelOnIterateBucket{
						Bucket: entriesBkt,
						cancel: dumpCancel,
					},
				},
			}, nil)

			if _, dumpErr := m.dumpHistory(&dumpTxn); !errors.Is(dumpErr, context.Canceled) {
				t.Fatalf("dumpHistory(canceled) = %v, want context.Canceled", dumpErr)
			}

			copyCtx, copyCancel := context.WithCancel(context.Background())
			defer copyCancel()
			copyTxn := makeTransaction(copyCtx, m, &mockBackendTxn{
				buckets: map[string]backend.Bucket{
					string(entriesBktKey): &cancelOnIterateBucket{
						Bucket: entriesBkt,
						cancel: copyCancel,
					},
				},
			}, nil)

			if copyErr := m.copyEntries(&copyTxn); !errors.Is(copyErr, context.Canceled) {
				t.Fatalf("copyEntries(canceled) = %v, want context.Canceled", copyErr)
			}

			return nil
		})
		if err != nil {
			t.Fatalf("ReadTransaction() failed: %v", err)
		}
	})

	t.Run("buildHistory propagates dumpHistory failure", func(t *testing.T) {
		var (
			src *kiroku.IOSource
			m   *Mojura[*testStruct]
			err error
		)

		if src, err = kiroku.NewIOSource(t.TempDir()); err != nil {
			t.Fatalf("NewIOSource() failed: %v", err)
		}

		opts := MakeOpts("build-history-fail", t.TempDir())
		opts.Source = src
		if m, err = New[*testStruct](opts, "users", "contacts", "groups", "tags"); err != nil {
			t.Fatalf("New() failed: %v", err)
		}
		t.Cleanup(func() {
			_ = m.Close()
		})

		// Seed an entry directly in the backend so hasEntries is true while kiroku meta remains empty.
		err = m.db.Transaction(func(btxn backend.Transaction) (err error) {
			return btxn.GetBucket(entriesBktKey).Put([]byte("00000001"), []byte(`{"id":"00000001"}`))
		})
		if err != nil {
			t.Fatalf("seed entry failed: %v", err)
		}

		origDB := m.db
		m.db = &splitReadWriteBackend{
			readDB: origDB,
			writeTxn: &mockBackendTxn{
				buckets: map[string]backend.Bucket{
					"meta": &mockBackendBucket{},
				},
			},
		}
		defer func() {
			m.db = origDB
		}()

		err = m.buildHistory()
		if !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("buildHistory() error = %v, want ErrNotInitialized", err)
		}

		if !strings.Contains(err.Error(), "error building history:") || !strings.Contains(err.Error(), "error encountered while dumping to history file:") {
			t.Fatalf("buildHistory() error = %q, want wrapped history dump context", err.Error())
		}
	})
}
