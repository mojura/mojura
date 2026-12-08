package mojura

import (
	"bytes"
	"context"
	stderrors "errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gdbu/errors"
	"github.com/mojura/backend"
	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
	"github.com/mojura/mojura/filters"
)

func waitForBatchQueueCount(t *testing.T, m *Mojura[*testStruct], want int) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		m.b.mux.Lock()
		got := len(m.b.calls)
		m.b.mux.Unlock()

		if got >= want {
			return
		}

		time.Sleep(time.Millisecond)
	}

	t.Fatalf("timed out waiting for %d queued batch calls", want)
}

func waitForMirrorSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func Test_Batcher_MaxBatchCalls(t *testing.T) {
	opts := MakeOpts("test", t.TempDir())
	opts.MaxBatchCalls = 2
	opts.MaxBatchDuration = 5 * time.Second
	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	var (
		wg   sync.WaitGroup
		errs = make([]error, 2)
		ids  = make([]string, 2)
		done = make(chan struct{})
	)

	start := time.Now()
	wg.Add(2)

	for i := 0; i < 2; i++ {
		idx := i
		go func() {
			defer wg.Done()
			entry := makeTestStruct("user_batch", "contact_batch", "group_batch", "batch value")
			errs[idx] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				var created *testStruct
				if created, err = txn.New(&entry); err != nil {
					return err
				}

				ids[idx] = created.ID
				return nil
			})
		}()
	}

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("concurrent Batch calls timed out; expected immediate flush at MaxBatchCalls")
	}

	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("Batch took %v, expected well under 1s", elapsed)
	}

	for i, err := range errs {
		if err != nil {
			t.Fatalf("Batch call %d failed: %v", i, err)
		}

		var got *testStruct
		if got, err = m.Get(ids[i]); err != nil {
			t.Fatalf("Get(%q) failed: %v", ids[i], err)
		}

		if got.Value != "batch value" {
			t.Fatalf("Get(%q).Value = %q, want %q", ids[i], got.Value, "batch value")
		}
	}
}

func Test_Batcher_RetryBatchFail(t *testing.T) {
	sentinelErr := errors.Error("sentinel batch failure")

	t.Run("retry true with error", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 3
		opts.MaxBatchDuration = 5 * time.Second
		opts.RetryBatchFail = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		var (
			wg   sync.WaitGroup
			errs = make([]error, 3)
			done = make(chan struct{})
		)

		wg.Add(3)
		go func() {
			defer wg.Done()
			v := makeTestStruct("u0", "c0", "g0", "v0")
			errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("id-0", &v)
				return err
			})
		}()

		waitForBatchQueueCount(t, m, 1)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u1", "c1", "g1", "v1")
			errs[1] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				if _, err = txn.Put("id-1", &v); err != nil {
					return err
				}

				return sentinelErr
			})
		}()

		waitForBatchQueueCount(t, m, 2)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u2", "c2", "g2", "v2")
			errs[2] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("id-2", &v)
				return err
			})
		}()

		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("batch calls timed out")
		}

		if errs[0] != nil {
			t.Fatalf("call 0 error = %v, want nil", errs[0])
		}

		if !stderrors.Is(errs[1], sentinelErr) {
			t.Fatalf("call 1 error = %v, want %v", errs[1], sentinelErr)
		}

		if errs[2] != nil {
			t.Fatalf("call 2 error = %v, want nil", errs[2])
		}

		if ok, err := m.Exists("id-0"); err != nil || !ok {
			t.Fatalf("Exists(id-0) = (%v, %v), want (true, nil)", ok, err)
		}

		if ok, err := m.Exists("id-1"); err != nil || ok {
			t.Fatalf("Exists(id-1) = (%v, %v), want (false, nil)", ok, err)
		}

		if ok, err := m.Exists("id-2"); err != nil || !ok {
			t.Fatalf("Exists(id-2) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("retry true with panic", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 3
		opts.MaxBatchDuration = 5 * time.Second
		opts.RetryBatchFail = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		var (
			wg   sync.WaitGroup
			errs = make([]error, 3)
			done = make(chan struct{})
		)

		wg.Add(3)
		go func() {
			defer wg.Done()
			v := makeTestStruct("u0", "c0", "g0", "v0")
			errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("panic-0", &v)
				return err
			})
		}()

		waitForBatchQueueCount(t, m, 1)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u1", "c1", "g1", "v1")
			errs[1] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, _ = txn.Put("panic-1", &v)
				panic("boom")
			})
		}()

		waitForBatchQueueCount(t, m, 2)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u2", "c2", "g2", "v2")
			errs[2] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("panic-2", &v)
				return err
			})
		}()

		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("batch calls timed out")
		}

		if errs[0] != nil {
			t.Fatalf("call 0 error = %v, want nil", errs[0])
		}

		if errs[1] == nil || errs[1].Error() != "panic caught: boom" {
			t.Fatalf("call 1 error = %v, want %q", errs[1], "panic caught: boom")
		}

		if errs[2] != nil {
			t.Fatalf("call 2 error = %v, want nil", errs[2])
		}

		if ok, err := m.Exists("panic-0"); err != nil || !ok {
			t.Fatalf("Exists(panic-0) = (%v, %v), want (true, nil)", ok, err)
		}

		if ok, err := m.Exists("panic-1"); err != nil || ok {
			t.Fatalf("Exists(panic-1) = (%v, %v), want (false, nil)", ok, err)
		}

		if ok, err := m.Exists("panic-2"); err != nil || !ok {
			t.Fatalf("Exists(panic-2) = (%v, %v), want (true, nil)", ok, err)
		}
	})

	t.Run("retry false", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 3
		opts.MaxBatchDuration = 5 * time.Second
		opts.RetryBatchFail = false
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		var (
			wg   sync.WaitGroup
			errs = make([]error, 3)
			done = make(chan struct{})
		)

		wg.Add(3)
		go func() {
			defer wg.Done()
			v := makeTestStruct("u0", "c0", "g0", "v0")
			errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("noretry-0", &v)
				return err
			})
		}()

		waitForBatchQueueCount(t, m, 1)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u1", "c1", "g1", "v1")
			errs[1] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				if _, err = txn.Put("noretry-1", &v); err != nil {
					return err
				}

				return sentinelErr
			})
		}()

		waitForBatchQueueCount(t, m, 2)

		go func() {
			defer wg.Done()
			v := makeTestStruct("u2", "c2", "g2", "v2")
			errs[2] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				_, err = txn.Put("noretry-2", &v)
				return err
			})
		}()

		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("batch calls timed out")
		}

		if !stderrors.Is(errs[0], sentinelErr) {
			t.Fatalf("call 0 error = %v, want wrapped %v", errs[0], sentinelErr)
		}

		if errs[0] == sentinelErr {
			t.Fatalf("call 0 error = %v, expected wrapped error rather than bare sentinel", errs[0])
		}

		if !stderrors.Is(errs[1], sentinelErr) {
			t.Fatalf("call 1 error = %v, want %v", errs[1], sentinelErr)
		}

		if errs[2] != nil {
			t.Fatalf("call 2 error = %v, want nil", errs[2])
		}

		if ok, err := m.Exists("noretry-0"); err != nil || ok {
			t.Fatalf("Exists(noretry-0) = (%v, %v), want (false, nil)", ok, err)
		}

		if ok, err := m.Exists("noretry-1"); err != nil || ok {
			t.Fatalf("Exists(noretry-1) = (%v, %v), want (false, nil)", ok, err)
		}

		if ok, err := m.Exists("noretry-2"); err != nil || !ok {
			t.Fatalf("Exists(noretry-2) = (%v, %v), want (true, nil)", ok, err)
		}
	})
}

func Test_Batcher_ContextCancellation(t *testing.T) {
	opts := MakeOpts("test", t.TempDir())
	opts.MaxBatchCalls = 3
	opts.MaxBatchDuration = 5 * time.Second
	opts.RetryBatchFail = true
	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	var (
		wg       sync.WaitGroup
		errs     = make([]error, 3)
		call1Ran bool
		done     = make(chan struct{})
	)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	wg.Add(3)
	go func() {
		defer wg.Done()
		v := makeTestStruct("u0", "c0", "g0", "v0")
		errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			_, err = txn.Put("ctx-0", &v)
			return err
		})
	}()

	waitForBatchQueueCount(t, m, 1)

	go func() {
		defer wg.Done()
		errs[1] = m.Batch(cancelledCtx, func(txn *Transaction[*testStruct]) (err error) {
			call1Ran = true
			return nil
		})
	}()

	waitForBatchQueueCount(t, m, 2)

	go func() {
		defer wg.Done()
		v := makeTestStruct("u2", "c2", "g2", "v2")
		errs[2] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			_, err = txn.Put("ctx-2", &v)
			return err
		})
	}()

	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("batch calls timed out")
	}

	if errs[0] != nil {
		t.Fatalf("call 0 error = %v, want nil", errs[0])
	}

	if !stderrors.Is(errs[1], context.Canceled) {
		t.Fatalf("call 1 error = %v, want context.Canceled", errs[1])
	}

	if call1Ran {
		t.Fatal("call 1 callback executed despite cancelled context")
	}

	if errs[2] != nil {
		t.Fatalf("call 2 error = %v, want nil", errs[2])
	}

	if ok, err := m.Exists("ctx-0"); err != nil || !ok {
		t.Fatalf("Exists(ctx-0) = (%v, %v), want (true, nil)", ok, err)
	}

	if ok, err := m.Exists("ctx-2"); err != nil || !ok {
		t.Fatalf("Exists(ctx-2) = (%v, %v), want (true, nil)", ok, err)
	}
}

func Test_Batcher_CloseAndMirror(t *testing.T) {
	t.Run("Close unblocks pending batch and rejects subsequent calls", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 4
		opts.MaxBatchDuration = 10 * time.Second
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		errCh := make(chan error, 1)
		go func() {
			errCh <- m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
				return nil
			})
		}()

		waitForBatchQueueCount(t, m, 1)

		start := time.Now()
		if err := m.Close(); err != nil {
			t.Fatalf("Close() failed: %v", err)
		}

		select {
		case err := <-errCh:
			if !stderrors.Is(err, errors.ErrIsClosed) {
				t.Fatalf("pending Batch error = %v, want ErrIsClosed", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Close() did not unblock pending Batch call promptly")
		}

		if elapsed := time.Since(start); elapsed >= time.Second {
			t.Fatalf("Close() took %v to unblock pending Batch", elapsed)
		}

		if err := m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
			return nil
		}); !stderrors.Is(err, errors.ErrIsClosed) {
			t.Fatalf("post-Close Batch error = %v, want ErrIsClosed", err)
		}

		if err := <-m.b.Append(context.Background(), func(txn *Transaction[*testStruct]) error {
			return nil
		}); !stderrors.Is(err, errors.ErrIsClosed) {
			t.Fatalf("post-Close batcher.Append error = %v, want ErrIsClosed", err)
		}
	})

	t.Run("Batch on mirror returns ErrMirrorCannotPerformWriteActions", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.IsMirror = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		err := m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
			return nil
		})
		if !stderrors.Is(err, ErrMirrorCannotPerformWriteActions) {
			t.Fatalf("mirror Batch error = %v, want ErrMirrorCannotPerformWriteActions", err)
		}
	})
}

func Test_Mojura_SnapshotAndMirrorPurge(t *testing.T) {
	sourceDir := t.TempDir()
	primaryDir := t.TempDir()
	mirrorDir := t.TempDir()

	src, err := kiroku.NewIOSource(sourceDir)
	if err != nil {
		t.Fatalf("NewIOSource() failed: %v", err)
	}

	primaryOpts := MakeOpts("test", primaryDir)
	primaryOpts.Source = src
	primary, err := New[*testStruct](primaryOpts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New(primary) failed: %v", err)
	}
	t.Cleanup(func() {
		_ = primary.Close()
	})

	e1 := makeTestStruct("user_keep_1", "c1", "g1", "keep 1")
	e2 := makeTestStruct("user_stale", "c2", "g2", "stale")
	e3 := makeTestStruct("user_keep_3", "c3", "g3", "keep 3")

	c1, err := primary.New(&e1)
	if err != nil {
		t.Fatalf("primary.New(e1) failed: %v", err)
	}

	c2, err := primary.New(&e2)
	if err != nil {
		t.Fatalf("primary.New(e2) failed: %v", err)
	}

	c3, err := primary.New(&e3)
	if err != nil {
		t.Fatalf("primary.New(e3) failed: %v", err)
	}

	initialCh := make(chan struct{})
	var initialOnce sync.Once

	mirrorOpts := MakeOpts("test", mirrorDir)
	mirrorOpts.IsMirror = true
	mirrorOpts.Source = src
	mirrorOpts.EndOfResultsDelay = 20 * time.Millisecond
	mirrorOpts.ErrorDelay = 20 * time.Millisecond
	mirrorOpts.OnImport = func(kt kiroku.Type, ar *action.Reader) {
		var count int
		_ = ar.ForEach(func(a action.Action) error {
			if string(a.Key) == c3.ID {
				count++
			}

			return nil
		})

		if count > 0 {
			initialOnce.Do(func() {
				close(initialCh)
			})
		}
	}

	mirror, err := New[*testStruct](mirrorOpts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New(mirror) failed: %v", err)
	}

	waitForMirrorSignal(t, initialCh, "initial mirror chunk sync")

	var ok bool
	if ok, err = mirror.Exists(c2.ID); err != nil || !ok {
		t.Fatalf("mirror.Exists(%q) before snapshot = (%v, %v), want (true, nil)", c2.ID, ok, err)
	}

	if err = mirror.Close(); err != nil {
		t.Fatalf("mirror.Close() failed: %v", err)
	}

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = primary.Snapshot(cancelledCtx); !stderrors.Is(err, context.Canceled) {
		t.Fatalf("Snapshot(cancelledCtx) error = %v, want context.Canceled", err)
	}

	if _, err = primary.Delete(c2.ID); err != nil {
		t.Fatalf("primary.Delete(%q) failed: %v", c2.ID, err)
	}

	if err = primary.Snapshot(context.Background()); err != nil {
		t.Fatalf("primary.Snapshot() failed: %v", err)
	}

	// Close primary to flush pending snapshot export synchronously to IOSource.
	if err = primary.Close(); err != nil {
		t.Fatalf("primary.Close() failed: %v", err)
	}

	var (
		snapshotMu      sync.Mutex
		snapshotTypes   []kiroku.Type
		snapshotActions []action.Action
		snapshotErr     error
		snapshotCh      = make(chan struct{})
		snapshotOnce    sync.Once
	)

	mirrorOpts.OnImport = func(kt kiroku.Type, ar *action.Reader) {
		var (
			readActions []action.Action
			readErr     error
		)

		readErr = ar.ForEach(func(a action.Action) error {
			readActions = append(readActions, a)
			return nil
		})

		snapshotMu.Lock()
		snapshotTypes = append(snapshotTypes, kt)
		snapshotActions = append(snapshotActions, readActions...)
		if readErr != nil && snapshotErr == nil {
			snapshotErr = readErr
		}
		snapshotMu.Unlock()

		if kt == kiroku.TypeSnapshot {
			snapshotOnce.Do(func() {
				close(snapshotCh)
			})
		}
	}

	mirror, err = New[*testStruct](mirrorOpts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New(mirror reopen) failed: %v", err)
	}
	t.Cleanup(func() {
		_ = mirror.Close()
	})

	waitForMirrorSignal(t, snapshotCh, "mirror snapshot import")

	snapshotMu.Lock()
	gotErr := snapshotErr
	gotTypes := append([]kiroku.Type(nil), snapshotTypes...)
	gotActions := append([]action.Action(nil), snapshotActions...)
	snapshotMu.Unlock()

	if gotErr != nil {
		t.Fatalf("OnImport action.Reader.ForEach failed: %v", gotErr)
	}

	hasSnapshotType := false
	for _, kt := range gotTypes {
		if kt == kiroku.TypeSnapshot {
			hasSnapshotType = true
			break
		}
	}

	if !hasSnapshotType {
		t.Fatalf("OnImport types = %v, expected TypeSnapshot", gotTypes)
	}

	if len(gotActions) != 2 {
		t.Fatalf("snapshot action count = %d, want 2", len(gotActions))
	}

	seenKeys := make(map[string]action.Type, len(gotActions))
	for _, a := range gotActions {
		seenKeys[string(a.Key)] = a.Type
	}

	if seenKeys[c1.ID] != action.TypeWrite || seenKeys[c3.ID] != action.TypeWrite {
		t.Fatalf("unexpected snapshot action keys/types: %v", seenKeys)
	}

	if ok, err = mirror.Exists(c2.ID); err != nil || ok {
		t.Fatalf("mirror.Exists(%q) after snapshot = (%v, %v), want (false, nil)", c2.ID, ok, err)
	}

	if _, err = mirror.Get(c2.ID); !stderrors.Is(err, ErrEntryNotFound) {
		t.Fatalf("mirror.Get(%q) after snapshot error = %v, want ErrEntryNotFound", c2.ID, err)
	}

	filteredStale, _, err := mirror.GetFiltered(NewFilteringOpts(filters.Match("users", "user_stale")))
	if err != nil {
		t.Fatalf("mirror.GetFiltered(stale user) failed: %v", err)
	}

	if len(filteredStale) != 0 {
		t.Fatalf("mirror.GetFiltered(stale user) len = %d, want 0", len(filteredStale))
	}

	allEntries, _, err := mirror.GetFiltered(NewFilteringOpts())
	if err != nil {
		t.Fatalf("mirror.GetFiltered(all) failed: %v", err)
	}

	if len(allEntries) != 2 {
		t.Fatalf("mirror.GetFiltered(all) len = %d, want 2", len(allEntries))
	}

	var currentIndex uint64
	if err = mirror.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (txnErr error) {
		if txnErr = txn.loadMeta(); txnErr != nil {
			return txnErr
		}

		currentIndex = txn.meta.CurrentIndex
		return nil
	}); err != nil {
		t.Fatalf("mirror.ReadTransaction(loadMeta) failed: %v", err)
	}

	if currentIndex != 3 {
		t.Fatalf("mirror meta.CurrentIndex = %d, want 3", currentIndex)
	}
}

func Test_Mojura_DumpHistoryNonNumericIDs(t *testing.T) {
	dir := t.TempDir()
	opts := MakeOpts("test", dir)

	m, err := New[*testStruct](opts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	a := makeTestStruct("u1", "c1", "g1", "alpha")
	b := makeTestStruct("u2", "c2", "g2", "beta")
	if _, err = m.Put("alpha", &a); err != nil {
		t.Fatalf("Put(alpha) failed: %v", err)
	}

	if _, err = m.Put("beta", &b); err != nil {
		t.Fatalf("Put(beta) failed: %v", err)
	}

	if err = m.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}

	kirPath := filepath.Join(dir, opts.FullName()+".kir")
	if err = os.Remove(kirPath); err != nil {
		t.Fatalf("Remove(%q) failed: %v", kirPath, err)
	}

	m, err = New[*testStruct](opts, "users", "contacts", "groups", "tags")
	if err != nil {
		t.Fatalf("reopen New() failed: %v", err)
	}
	t.Cleanup(func() {
		_ = m.Close()
	})

	var currentIndex uint64
	if err = m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (txnErr error) {
		if txnErr = txn.loadMeta(); txnErr != nil {
			return txnErr
		}

		currentIndex = txn.meta.CurrentIndex
		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction(loadMeta) failed: %v", err)
	}

	if currentIndex != 0 {
		t.Fatalf("meta.CurrentIndex after non-numeric dumpHistory = %d, want 0", currentIndex)
	}

	c := makeTestStruct("u3", "c3", "g3", "gamma")
	created, err := m.New(&c)
	if err != nil {
		t.Fatalf("New() after rebuild failed: %v", err)
	}

	if created.ID != "00000000" {
		t.Fatalf("created.ID = %q, want %q", created.ID, "00000000")
	}
}

func Test_Wrappers_And_NopBlockWriter(t *testing.T) {
	t.Run("nil and zero-value ReadWrapper return ErrIsClosed", func(t *testing.T) {
		var (
			nilRW  *ReadWrapper[*testStruct]
			zeroRW ReadWrapper[*testStruct]
		)

		for _, tc := range []struct {
			name string
			rw   *ReadWrapper[*testStruct]
		}{
			{name: "nil", rw: nilRW},
			{name: "zero-value", rw: &zeroRW},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := tc.rw.Exists("id"); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("Exists error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.rw.Get("id"); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("Get error = %v, want ErrIsClosed", err)
				}

				if _, _, err := tc.rw.GetFiltered(nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("GetFiltered error = %v, want ErrIsClosed", err)
				}

				if _, _, err := tc.rw.GetFilteredIDs(nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("GetFilteredIDs error = %v, want ErrIsClosed", err)
				}

				if _, _, err := tc.rw.AppendFiltered(nil, nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("AppendFiltered error = %v, want ErrIsClosed", err)
				}

				if _, _, err := tc.rw.AppendFilteredIDs(nil, nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("AppendFilteredIDs error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.rw.GetFirst(nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("GetFirst error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.rw.GetLast(nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("GetLast error = %v, want ErrIsClosed", err)
				}

				if err := tc.rw.ForEach(func(string, *testStruct) error { return nil }, nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("ForEach error = %v, want ErrIsClosed", err)
				}

				if err := tc.rw.ForEachID(func(string) error { return nil }, nil); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("ForEachID error = %v, want ErrIsClosed", err)
				}
			})
		}
	})

	t.Run("nil and zero-value WriteWrapper return ErrIsClosed", func(t *testing.T) {
		var (
			nilWW  *WriteWrapper[*testStruct]
			zeroWW WriteWrapper[*testStruct]
		)

		for _, tc := range []struct {
			name string
			ww   *WriteWrapper[*testStruct]
		}{
			{name: "nil", ww: nilWW},
			{name: "zero-value", ww: &zeroWW},
		} {
			t.Run(tc.name, func(t *testing.T) {
				v := makeTestStruct("u", "c", "g", "v")
				if _, err := tc.ww.New(&v); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("New error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.ww.Put("id", &v); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("Put error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.ww.Update("id", func(s *testStruct) error { return nil }); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("Update error = %v, want ErrIsClosed", err)
				}

				if _, err := tc.ww.Delete("id"); !stderrors.Is(err, errors.ErrIsClosed) {
					t.Fatalf("Delete error = %v, want ErrIsClosed", err)
				}
			})
		}
	})

	t.Run("valid ReadWrapper, WriteWrapper, and Wrapper", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("test", t.TempDir()), "users", "contacts", "groups", "tags")

		rw := MakeReadWrapper(m)
		ww := MakeWriteWrapper(m)
		w := MakeWrapper(m)

		v1 := makeTestStruct("u1", "c1", "g1", "one")
		created1, err := ww.New(&v1)
		if err != nil {
			t.Fatalf("WriteWrapper.New failed: %v", err)
		}

		v2 := makeTestStruct("u1", "c2", "g1", "two")
		if _, err = ww.Put("custom-2", &v2); err != nil {
			t.Fatalf("WriteWrapper.Put failed: %v", err)
		}

		updated2, err := w.Update("custom-2", func(s *testStruct) error {
			s.Value = "two-updated"
			return nil
		})
		if err != nil {
			t.Fatalf("Wrapper.Update failed: %v", err)
		}

		if updated2.Value != "two-updated" {
			t.Fatalf("updated Value = %q, want %q", updated2.Value, "two-updated")
		}

		var ok bool
		if ok, err = rw.Exists(created1.ID); err != nil || !ok {
			t.Fatalf("ReadWrapper.Exists = (%v, %v), want (true, nil)", ok, err)
		}

		got, err := rw.Get("custom-2")
		if err != nil || got.Value != "two-updated" {
			t.Fatalf("ReadWrapper.Get = (%v, %v), want value %q", got, err, "two-updated")
		}

		opts := NewFilteringOpts(filters.Match("users", "u1"))
		filtered, _, err := rw.GetFiltered(opts)
		if err != nil || len(filtered) != 2 {
			t.Fatalf("ReadWrapper.GetFiltered = (%d items, %v), want 2", len(filtered), err)
		}

		filteredIDs, _, err := rw.GetFilteredIDs(opts)
		if err != nil || len(filteredIDs) != 2 {
			t.Fatalf("ReadWrapper.GetFilteredIDs = (%v, %v), want len 2", filteredIDs, err)
		}

		appended, _, err := rw.AppendFiltered([]*testStruct{newTestStruct("pre", "c", "g", "pre")}, opts)
		if err != nil || len(appended) != 3 {
			t.Fatalf("ReadWrapper.AppendFiltered = (%d items, %v), want 3", len(appended), err)
		}

		appendedIDs, _, err := rw.AppendFilteredIDs([]string{"pre"}, opts)
		if err != nil || len(appendedIDs) != 3 {
			t.Fatalf("ReadWrapper.AppendFilteredIDs = (%v, %v), want len 3", appendedIDs, err)
		}

		first, err := rw.GetFirst(opts)
		if err != nil || first.ID != created1.ID {
			t.Fatalf("ReadWrapper.GetFirst = (%v, %v), want ID %q", first, err, created1.ID)
		}

		last, err := w.GetLast(opts)
		if err != nil || last.ID != "custom-2" {
			t.Fatalf("Wrapper.GetLast = (%v, %v), want ID %q", last, err, "custom-2")
		}

		var seenValues []string
		if err = rw.ForEach(func(_ string, val *testStruct) error {
			seenValues = append(seenValues, val.Value)
			return nil
		}, opts); err != nil || len(seenValues) != 2 {
			t.Fatalf("ReadWrapper.ForEach = (%v, %v), want 2 items", seenValues, err)
		}

		var seenIDs []string
		if err = w.ForEachID(func(id string) error {
			seenIDs = append(seenIDs, id)
			return nil
		}, opts); err != nil || len(seenIDs) != 2 {
			t.Fatalf("Wrapper.ForEachID = (%v, %v), want 2 IDs", seenIDs, err)
		}

		deleted, err := ww.Delete("custom-2")
		if err != nil || deleted.ID != "custom-2" {
			t.Fatalf("WriteWrapper.Delete = (%v, %v), want ID %q", deleted, err, "custom-2")
		}

		if ok, err = w.Exists("custom-2"); err != nil || ok {
			t.Fatalf("Wrapper.Exists after delete = (%v, %v), want (false, nil)", ok, err)
		}
	})

	t.Run("nopBlockWriter Write and Meta", func(t *testing.T) {
		var bw nopBlockWriter
		if err := bw.Write([]byte("payload")); err != nil {
			t.Fatalf("nopBlockWriter.Write error = %v, want nil", err)
		}

		if meta := bw.Meta(); meta != (kiroku.Meta{}) {
			t.Fatalf("nopBlockWriter.Meta = %+v, want zero kiroku.Meta", meta)
		}
	})
}

func Test_Transaction_PublicMethods(t *testing.T) {
	m := newTestDB(t, MakeOpts("test", t.TempDir()), "users", "contacts", "groups", "tags")

	var id1, id2, id3 string
	if err := m.Transaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		e1 := makeTestStruct("u1", "c1", "g1", "first")
		e2 := makeTestStruct("u1", "c2", "g1", "second")
		e3 := makeTestStruct("u2", "c3", "g2", "third")

		c1, err := txn.New(&e1)
		if err != nil {
			return err
		}
		id1 = c1.ID

		c2, err := txn.New(&e2)
		if err != nil {
			return err
		}
		id2 = c2.ID

		c3, err := txn.New(&e3)
		if err != nil {
			return err
		}
		id3 = c3.ID

		updated, err := txn.Update(id2, func(s *testStruct) error {
			s.Value = "second-updated"
			s.ContactID = "c2-updated"
			return nil
		})
		if err != nil {
			return err
		}

		if updated.Value != "second-updated" {
			t.Fatalf("txn.Update Value = %q, want %q", updated.Value, "second-updated")
		}

		return nil
	}); err != nil {
		t.Fatalf("Transaction() failed: %v", err)
	}

	if err := m.ReadTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
		var ok bool
		if ok, err = txn.Exists(id1); err != nil || !ok {
			t.Fatalf("txn.Exists(%q) = (%v, %v), want (true, nil)", id1, ok, err)
		}

		if ok, err = txn.Exists("missing"); err != nil || ok {
			t.Fatalf("txn.Exists(missing) = (%v, %v), want (false, nil)", ok, err)
		}

		opts := NewFilteringOpts(filters.Match("users", "u1"))
		appended, _, err := txn.AppendFiltered([]*testStruct{newTestStruct("pre", "c", "g", "pre")}, opts)
		if err != nil {
			return err
		}

		if len(appended) != 3 || appended[1].ID != id1 || appended[2].Value != "second-updated" {
			t.Fatalf("txn.AppendFiltered unexpected result: %+v", appended)
		}

		appendedIDs, _, err := txn.AppendFilteredIDs([]string{"pre"}, opts)
		if err != nil {
			return err
		}

		if len(appendedIDs) != 3 || appendedIDs[0] != "pre" || appendedIDs[1] != id1 || appendedIDs[2] != id2 {
			t.Fatalf("txn.AppendFilteredIDs = %v, want [pre %s %s]", appendedIDs, id1, id2)
		}

		first, err := txn.GetFirst(opts)
		if err != nil || first.ID != id1 {
			t.Fatalf("txn.GetFirst(u1) = (%v, %v), want ID %q", first, err, id1)
		}

		last, err := txn.GetLast(opts)
		if err != nil || last.ID != id2 {
			t.Fatalf("txn.GetLast(u1) = (%v, %v), want ID %q", last, err, id2)
		}

		if _, err = txn.GetFirst(NewFilteringOpts(filters.Match("users", "no-such-user"))); !stderrors.Is(err, ErrEntryNotFound) {
			t.Fatalf("txn.GetFirst(missing) error = %v, want ErrEntryNotFound", err)
		}

		if _, err = txn.GetLast(NewFilteringOpts(filters.Match("users", "no-such-user"))); !stderrors.Is(err, ErrEntryNotFound) {
			t.Fatalf("txn.GetLast(missing) error = %v, want ErrEntryNotFound", err)
		}

		if ok, err = txn.Exists(id3); err != nil || !ok {
			t.Fatalf("txn.Exists(%q) = (%v, %v), want (true, nil)", id3, ok, err)
		}

		return nil
	}); err != nil {
		t.Fatalf("ReadTransaction() failed: %v", err)
	}
}

func Test_Batcher_CallbackErrIsClosed(t *testing.T) {
	t.Run("RetryBatchFail true retries healthy calls around callback ErrIsClosed", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 3
		opts.MaxBatchDuration = 5 * time.Second
		opts.RetryBatchFail = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		var (
			wg   sync.WaitGroup
			errs = make([]error, 3)
			ids  = make([]string, 3)
		)

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				created, err := txn.New(&testStruct{UserID: "u1", Value: "first"})
				if err != nil {
					return err
				}
				ids[0] = created.ID
				return nil
			})
		}()
		waitForBatchQueueCount(t, m, 1)

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[1] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
				return errors.ErrIsClosed
			})
		}()
		waitForBatchQueueCount(t, m, 2)

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[2] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
				created, err := txn.New(&testStruct{UserID: "u2", Value: "third"})
				if err != nil {
					return err
				}
				ids[2] = created.ID
				return nil
			})
		}()

		wg.Wait()

		if errs[0] != nil {
			t.Fatalf("errs[0] = %v, want nil", errs[0])
		}

		if !stderrors.Is(errs[1], errors.ErrIsClosed) {
			t.Fatalf("errs[1] = %v, want ErrIsClosed", errs[1])
		}

		if errs[2] != nil {
			t.Fatalf("errs[2] = %v, want nil", errs[2])
		}

		if _, err := m.Get(ids[0]); err != nil {
			t.Fatalf("Get(%q) failed: %v", ids[0], err)
		}

		if _, err := m.Get(ids[2]); err != nil {
			t.Fatalf("Get(%q) failed: %v", ids[2], err)
		}
	})

	t.Run("RetryBatchFail false wraps callback ErrIsClosed for preceding call", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.MaxBatchCalls = 2
		opts.MaxBatchDuration = 5 * time.Second
		opts.RetryBatchFail = false
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		var (
			wg   sync.WaitGroup
			errs = make([]error, 2)
		)

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[0] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
				_, err := txn.New(&testStruct{UserID: "u1", Value: "first"})
				return err
			})
		}()
		waitForBatchQueueCount(t, m, 1)

		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[1] = m.Batch(context.Background(), func(txn *Transaction[*testStruct]) error {
				return errors.ErrIsClosed
			})
		}()

		wg.Wait()

		if errs[0] == nil || errs[0] == errors.ErrIsClosed || !strings.Contains(errs[0].Error(), "error occurred within batch") {
			t.Fatalf("errs[0] = %v, want wrapped batch error", errs[0])
		}

		if !stderrors.Is(errs[1], errors.ErrIsClosed) {
			t.Fatalf("errs[1] = %v, want ErrIsClosed", errs[1])
		}
	})
}

func Test_Mojura_MirrorInitAndDrain(t *testing.T) {
	t.Run("mirrorInitialization failure does not store typed-nil closer", func(t *testing.T) {
		src, err := kiroku.NewIOSource(t.TempDir())
		if err != nil {
			t.Fatalf("NewIOSource() failed: %v", err)
		}

		blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err = os.WriteFile(blockingFile, []byte("x"), 0o600); err != nil {
			t.Fatalf("WriteFile() failed: %v", err)
		}

		opts := MakeOpts("test", blockingFile)
		opts.IsMirror = true
		opts.Source = src

		var m Mojura[*testStruct]
		m.opts = &opts

		err = m.mirrorInitialization()
		if err == nil || !strings.Contains(err.Error(), "error initializing consumer:") {
			t.Fatalf("mirrorInitialization() error = %v, want wrapped consumer init error", err)
		}

		if m.c != nil {
			t.Fatalf("m.c = %#v, want untyped nil", m.c)
		}

		if closeErr := m.closeResources(); closeErr != nil {
			t.Fatalf("closeResources() failed: %v", closeErr)
		}
	})

	t.Run("importTransaction drains while closed until dbClosed", func(t *testing.T) {
		opts := MakeOpts("test", t.TempDir())
		opts.IsMirror = true
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		m.mux.Lock()
		m.closed = true
		m.mux.Unlock()

		var createdID string
		if err := m.importTransaction(context.Background(), func(txn *Transaction[*testStruct]) (err error) {
			created, err := txn.new(&testStruct{UserID: "u1", Value: "drained"})
			if err != nil {
				return err
			}

			createdID = created.ID
			return nil
		}); err != nil {
			t.Fatalf("importTransaction() while draining failed: %v", err)
		}

		if createdID == "" {
			t.Fatal("expected imported entry ID")
		}

		m.mux.Lock()
		m.closed = false
		m.mux.Unlock()

		if err := m.Close(); err != nil {
			t.Fatalf("Close() failed: %v", err)
		}

		if err := m.importTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
			return nil
		}); !stderrors.Is(err, errors.ErrIsClosed) {
			t.Fatalf("importTransaction() after Close() = %v, want ErrIsClosed", err)
		}
	})
}

func Test_Mojura_Reindex_CancelledContext(t *testing.T) {
	opts := MakeOpts("test", t.TempDir())
	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	item := makeTestStruct("user_1", "contact_1", "group_1", "value")
	if _, err := m.New(&item); err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := m.Reindex(ctx); !stderrors.Is(err, context.Canceled) {
		t.Fatalf("Reindex(cancelled) = %v, want context.Canceled", err)
	}

	got, err := m.GetFirst(NewFilteringOpts(filters.Match("users", "user_1")))
	if err != nil || got.ID != item.ID {
		t.Fatalf("GetFirst() after cancelled Reindex = (%v, %v), want ID %q", got, err, item.ID)
	}
}

func encodeTestAction(t *testing.T, a action.Action) (block kiroku.Block) {
	t.Helper()

	var buf bytes.Buffer
	if err := enkodo.NewWriter(&buf).Encode(&a); err != nil {
		t.Fatalf("Encode(action) failed: %v", err)
	}

	return buf.Bytes()
}

func Test_Mojura_ProcessBlock_EdgeCases(t *testing.T) {
	t.Run("corrupt block TypeUnset unknown type and write errors", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("proc-block", t.TempDir()), "users", "contacts", "groups", "tags")

		type testcase struct {
			name         string
			block        kiroku.Block
			wantErr      bool
			wantContains string
			wantSentinel error
		}

		var tests = []testcase{
			{
				name:         "corrupt enkodo block",
				block:        kiroku.Block{0x01},
				wantErr:      true,
				wantContains: "error decoding action:",
			},
			{
				name:  "TypeUnset is ignored",
				block: encodeTestAction(t, action.Action{Type: action.TypeUnset, Key: []byte("k1")}),
			},
			{
				name:  "unknown action type is ignored",
				block: encodeTestAction(t, action.Action{Type: action.Type(99), Key: []byte("k1")}),
			},
			{
				name:         "TypeWrite corrupt value bytes",
				block:        encodeTestAction(t, action.Action{Type: action.TypeWrite, Key: []byte("k1"), Value: []byte("{bad-json")}),
				wantErr:      true,
				wantContains: "error getting new value from bytes:",
			},
			{
				name:         "TypeWrite empty key fails put",
				block:        encodeTestAction(t, action.Action{Type: action.TypeWrite, Key: nil, Value: []byte(`{"value":"v"}`)}),
				wantErr:      true,
				wantContains: "error putting entry <>:",
				wantSentinel: ErrEmptyEntryID,
			},
			{
				name:  "TypeDelete missing entry succeeds",
				block: encodeTestAction(t, action.Action{Type: action.TypeDelete, Key: []byte("does-not-exist")}),
			},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				err := m.importTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
					return txn.processBlock(tt.block)
				})
				if (err != nil) != tt.wantErr {
					t.Fatalf("processBlock() error = %v, wantErr = %v", err, tt.wantErr)
				}

				if tt.wantContains != "" && !strings.Contains(err.Error(), tt.wantContains) {
					t.Fatalf("processBlock() error = %q, want substring %q", err.Error(), tt.wantContains)
				}

				if tt.wantSentinel != nil && !stderrors.Is(err, tt.wantSentinel) {
					t.Fatalf("processBlock() error = %v, want sentinel %v", err, tt.wantSentinel)
				}
			})
		}
	})

	t.Run("TypeDelete corrupt existing value deleteEntry and unsetRelationships failures", func(t *testing.T) {
		m := newTestDB(t, MakeOpts("proc-del-errs", t.TempDir()), "users", "contacts", "groups", "tags")

		// Corrupt entry bytes -> t.get returns unmarshal error.
		if err := m.db.Transaction(func(btxn backend.Transaction) error {
			return btxn.GetBucket(entriesBktKey).Put([]byte("corrupt-del"), []byte("{not-json"))
		}); err != nil {
			t.Fatalf("seeding corrupt entry failed: %v", err)
		}

		delCorrupt := encodeTestAction(t, action.Action{Type: action.TypeDelete, Key: []byte("corrupt-del")})
		err := m.importTransaction(context.Background(), func(txn *Transaction[*testStruct]) error {
			return txn.processBlock(delCorrupt)
		})
		if err == nil || !strings.Contains(err.Error(), "error getting entry <corrupt-del>:") {
			t.Fatalf("processBlock(TypeDelete corrupt) = %v, want get entry error", err)
		}

		// deleteEntry failure during TypeDelete when entry does not exist (ErrEntryNotFound) or exists.
		delErr := stderrors.New("delete entry failed")
		delMissingBkt := encodeTestAction(t, action.Action{Type: action.TypeDelete, Key: []byte("missing-bkt")})
		missingTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{deleteErr: delErr},
			},
		}, nil)
		err = missingTxn.processBlock(delMissingBkt)
		if !stderrors.Is(err, delErr) || !strings.Contains(err.Error(), "error deleting entry <missing-bkt>:") {
			t.Fatalf("processBlock(TypeDelete deleteEntry error) = %v, want wrapped %v", err, delErr)
		}

		// Missing relationships bucket during TypeDelete unsetRelationships.
		validBytes, err := m.marshal(newTestStruct("u1", "c1", "g1", "val"))
		if err != nil {
			t.Fatalf("marshal failed: %v", err)
		}

		noRelTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				"entries": &mockBackendBucket{
					data: map[string][]byte{"id-1": validBytes},
				},
			},
		}, nil)
		delValid := encodeTestAction(t, action.Action{Type: action.TypeDelete, Key: []byte("id-1")})
		err = noRelTxn.processBlock(delValid)
		if !stderrors.Is(err, ErrNotInitialized) || !strings.Contains(err.Error(), "error unsetting relationships <id-1>:") {
			t.Fatalf("processBlock(TypeDelete missing relationships bucket) = %v, want ErrNotInitialized", err)
		}
	})
}

func Test_Mojura_OnImport_And_ImportReader_Errors(t *testing.T) {
	t.Run("importReader snapshot purge error and corrupt block error", func(t *testing.T) {
		var (
			dbDir  = t.TempDir()
			called bool
			dbOpts = MakeOpts("import-db", dbDir)
		)

		dbOpts.IsMirror = true
		dbOpts.OnImport = func(kiroku.Type, *action.Reader) {
			called = true
		}

		m := newTestDB(t, dbOpts, "users", "contacts", "groups", "tags")

		// Encode a block with invalid entry JSON inside a valid kiroku stream.
		var buf bytes.Buffer
		badBlock := encodeTestAction(t, action.Action{
			Type:  action.TypeWrite,
			Key:   []byte("k1"),
			Value: []byte("{bad-json"),
		})
		if err := enkodo.NewWriter(&buf).Encode(badBlock); err != nil {
			t.Fatalf("Encode(kiroku.Block) failed: %v", err)
		}

		reader := kiroku.NewReader(bytes.NewReader(buf.Bytes()))
		err := m.onImport(kiroku.TypeChunk, reader)
		if err == nil || !strings.Contains(err.Error(), "Mojura.importReader(): error during r.ForEach:") {
			t.Fatalf("onImport(corrupt block) error = %v, want importReader r.ForEach error", err)
		}

		if called {
			t.Fatal("OnImport callback should not be invoked when importReader fails")
		}

		// Snapshot purge failure inside importReader.
		badPurgeTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
			buckets:      map[string]backend.Bucket{},
			deleteErrors: map[string]error{"entries": stderrors.New("purge fail")},
		}, nil)
		if err = m.importReader(&badPurgeTxn, kiroku.TypeSnapshot, reader); err == nil || !strings.Contains(err.Error(), "purge fail") {
			t.Fatalf("importReader(TypeSnapshot purge error) = %v, want purge fail", err)
		}

		// onImport when dbClosed is true returns ErrIsClosed.
		if err = m.Close(); err != nil {
			t.Fatalf("Close() failed: %v", err)
		}

		if err = m.onImport(kiroku.TypeChunk, reader); !stderrors.Is(err, errors.ErrIsClosed) {
			t.Fatalf("onImport(closed) = %v, want ErrIsClosed", err)
		}
	})
}
