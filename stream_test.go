package mojura

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sync"
	"testing"

	"github.com/mojura/backend"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
	"github.com/mojura/mojura/filters"
)

type errWriter struct {
	err error
}

func (w errWriter) Write([]byte) (n int, err error) {
	return 0, w.err
}

type errReader struct {
	err error
}

func (r errReader) Read([]byte) (n int, err error) {
	return 0, r.err
}

type countingStreamEncoder struct {
	newEnc      NewEncoderFunc
	newDec      NewDecoderFunc
	encodeErr   error
	decodeErr   error
	encodeCalls int
	decodeCalls int
}

func (e *countingStreamEncoder) NewEncoder(w io.Writer) (enc Encoder) {
	return &countingEncoder{
		parent: e,
		inner:  e.newEnc(w),
	}
}

func (e *countingStreamEncoder) NewDecoder(r io.Reader) (dec Decoder) {
	return &countingDecoder{
		parent: e,
		inner:  e.newDec(r),
	}
}

type countingEncoder struct {
	parent *countingStreamEncoder
	inner  Encoder
}

func (e *countingEncoder) Encode(v any) (err error) {
	e.parent.encodeCalls++
	if e.parent.encodeErr != nil {
		return e.parent.encodeErr
	}

	return e.inner.Encode(v)
}

type countingDecoder struct {
	parent *countingStreamEncoder
	inner  Decoder
}

func (d *countingDecoder) Decode(v any) (err error) {
	d.parent.decodeCalls++
	if d.parent.decodeErr != nil {
		return d.parent.decodeErr
	}

	return d.inner.Decode(v)
}

type streamMockBucket struct {
	mockBackendBucket

	mu         sync.Mutex
	getCalls   int
	putCalls   int
	readCalls  int
	writeCalls int
	readErr    error
	writeErr   error
}

var (
	_ backend.Bucket = (*streamMockBucket)(nil)
	_ streamReader   = (*streamMockBucket)(nil)
	_ streamWriter   = (*streamMockBucket)(nil)
)

func newStreamMockBucket() (b *streamMockBucket) {
	return &streamMockBucket{
		mockBackendBucket: mockBackendBucket{
			data:       make(map[string][]byte),
			subBuckets: make(map[string]backend.Bucket),
		},
	}
}

func (b *streamMockBucket) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.subBuckets == nil {
		b.subBuckets = make(map[string]backend.Bucket)
	}

	if bkt = b.subBuckets[string(key)]; bkt != nil {
		return bkt, nil
	}

	bkt = newStreamMockBucket()
	b.subBuckets[string(key)] = bkt
	return bkt, nil
}

func (b *streamMockBucket) Get(key []byte) (value []byte) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.getCalls++
	return b.mockBackendBucket.Get(key)
}

func (b *streamMockBucket) Put(key, value []byte) (err error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.putCalls++
	return b.mockBackendBucket.Put(key, value)
}

func (b *streamMockBucket) Read(key []byte, fn func(io.ReadSeeker) error) (err error) {
	b.mu.Lock()
	b.readCalls++
	readErr := b.readErr
	raw, ok := b.data[string(key)]
	var copied []byte
	if ok {
		copied = append([]byte(nil), raw...)
	}
	b.mu.Unlock()

	if readErr != nil {
		return readErr
	}

	if !ok {
		return os.ErrNotExist
	}

	return fn(bytes.NewReader(copied))
}

func (b *streamMockBucket) Write(key []byte, fn func(io.Writer) error) (err error) {
	b.mu.Lock()
	b.writeCalls++
	writeErr := b.writeErr
	b.mu.Unlock()

	if writeErr != nil {
		return writeErr
	}

	var buf bytes.Buffer
	if err = fn(&buf); err != nil {
		return err
	}

	b.mu.Lock()
	if b.data == nil {
		b.data = make(map[string][]byte)
	}

	b.data[string(key)] = append([]byte(nil), buf.Bytes()...)
	b.mu.Unlock()
	return nil
}

func (b *streamMockBucket) counts() (gets, puts, reads, writes int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.getCalls, b.putCalls, b.readCalls, b.writeCalls
}

func (b *streamMockBucket) resetCounts() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.getCalls = 0
	b.putCalls = 0
	b.readCalls = 0
	b.writeCalls = 0
}

type streamMockBackend struct {
	mu      sync.Mutex
	buckets map[string]backend.Bucket
	entries *streamMockBucket
}

func newStreamMockBackend() (db *streamMockBackend) {
	entries := newStreamMockBucket()
	return &streamMockBackend{
		entries: entries,
		buckets: map[string]backend.Bucket{
			string(entriesBktKey): entries,
		},
	}
}

func (db *streamMockBackend) Transaction(fn func(backend.Transaction) error) (err error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	return fn(&streamMockTxn{db: db})
}

func (db *streamMockBackend) ReadTransaction(fn func(backend.Transaction) error) (err error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	return fn(&streamMockTxn{db: db})
}

func (db *streamMockBackend) Close() (err error) {
	return nil
}

type streamMockTxn struct {
	db *streamMockBackend
}

func (t *streamMockTxn) GetBucket(key []byte) (bkt backend.Bucket) {
	return t.db.buckets[string(key)]
}

func (t *streamMockTxn) GetOrCreateBucket(key []byte) (bkt backend.Bucket, err error) {
	if bkt = t.db.buckets[string(key)]; bkt != nil {
		return bkt, nil
	}

	bkt = newStreamMockBucket()
	t.db.buckets[string(key)] = bkt
	return bkt, nil
}

func (t *streamMockTxn) DeleteBucket(key []byte) (err error) {
	delete(t.db.buckets, string(key))
	return nil
}

func Test_DefaultEncoder_Encode_Decode(t *testing.T) {
	t.Run("round trip", func(t *testing.T) {
		in := newTestStruct("u1", "c1", "g1", "stream-value")
		in.SetID("00000001")

		var buf bytes.Buffer
		if err := defaultNewEncoder(&buf).Encode(in); err != nil {
			t.Fatalf("Encode() failed: %v", err)
		}

		var out *testStruct
		if err := defaultNewDecoder(&buf).Decode(&out); err != nil {
			t.Fatalf("Decode() failed: %v", err)
		}

		if !reflect.DeepEqual(out, in) {
			t.Fatalf("Decode() = %+v, want %+v", out, in)
		}
	})

	t.Run("error paths", func(t *testing.T) {
		writeErr := errors.New("write failed")
		readErr := errors.New("read failed")

		if err := defaultNewEncoder(&bytes.Buffer{}).Encode(make(chan int)); err == nil {
			t.Fatal("Encode(chan) succeeded unexpectedly")
		}

		if err := defaultNewEncoder(errWriter{err: writeErr}).Encode(map[string]string{"k": "v"}); !errors.Is(err, writeErr) {
			t.Fatalf("Encode(errWriter) error = %v, want %v", err, writeErr)
		}

		var out testStruct
		if err := defaultNewDecoder(bytes.NewReader([]byte("{invalid"))).Decode(&out); err == nil {
			t.Fatal("Decode(invalid JSON) succeeded unexpectedly")
		}

		if err := defaultNewDecoder(bytes.NewReader(nil)).Decode(&out); !errors.Is(err, io.EOF) {
			t.Fatalf("Decode(empty) error = %v, want io.EOF", err)
		}

		if err := defaultNewDecoder(errReader{err: readErr}).Decode(&out); !errors.Is(err, readErr) {
			t.Fatalf("Decode(errReader) error = %v, want %v", err, readErr)
		}
	})
}

func Test_Stream_Get(t *testing.T) {
	db := newStreamMockBackend()
	opts := MakeOpts("stream-get", t.TempDir())
	opts.Initializer = &mockBackendInitializer{db: db}

	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	in := makeTestStruct("u1", "c1", "g1", "hello")
	created, err := m.New(&in)
	if err != nil {
		t.Fatalf("New() failed: %v", err)
	}

	db.entries.resetCounts()

	got, err := m.Get(created.ID)
	if err != nil {
		t.Fatalf("Get() failed: %v", err)
	}

	if got.Value != "hello" || got.ID != created.ID {
		t.Fatalf("Get() = %+v, want ID=%q Value=%q", got, created.ID, "hello")
	}

	gets, _, reads, _ := db.entries.counts()
	if reads != 1 || gets != 0 {
		t.Fatalf("entries counts after Get = (gets=%d, reads=%d), want (0, 1)", gets, reads)
	}

	t.Run("maps os.ErrNotExist to ErrEntryNotFound", func(t *testing.T) {
		db.entries.resetCounts()
		if _, err := m.Get("missing-id"); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("Get(missing) error = %v, want ErrEntryNotFound", err)
		}

		gets, _, reads, _ := db.entries.counts()
		if reads != 1 || gets != 0 {
			t.Fatalf("entries counts after missing Get = (gets=%d, reads=%d), want (0, 1)", gets, reads)
		}

		db.entries.readErr = fmt.Errorf("lookup failed: %w", os.ErrNotExist)
		defer func() { db.entries.readErr = nil }()

		if _, err := m.Get(created.ID); !errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("Get(wrapped os.ErrNotExist) error = %v, want ErrEntryNotFound", err)
		}
	})

	t.Run("propagates storage corruption errors directly", func(t *testing.T) {
		corruptErr := errors.New("checksum mismatch")
		db.entries.readErr = corruptErr
		defer func() { db.entries.readErr = nil }()

		_, err := m.Get(created.ID)
		if !errors.Is(err, corruptErr) {
			t.Fatalf("Get(corruptErr) error = %v, want %v", err, corruptErr)
		}

		if errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("Get(corruptErr) error = %v, must not be ErrEntryNotFound", err)
		}
	})

	t.Run("propagates decode errors", func(t *testing.T) {
		db.entries.mu.Lock()
		db.entries.data["bad-json"] = []byte("{not-json")
		db.entries.mu.Unlock()

		if _, err := m.Get("bad-json"); err == nil || errors.Is(err, ErrEntryNotFound) {
			t.Fatalf("Get(bad-json) error = %v, want JSON decode error", err)
		}
	})
}

func Test_Stream_Put_New_Update(t *testing.T) {
	t.Run("uses Bucket.Write and replays via Kiroku", func(t *testing.T) {
		sourceDir := t.TempDir()
		src1, err := kiroku.NewIOSource(sourceDir)
		if err != nil {
			t.Fatalf("NewIOSource(1) failed: %v", err)
		}

		db := newStreamMockBackend()
		opts1 := MakeOpts("stream-write", t.TempDir())
		opts1.Initializer = &mockBackendInitializer{db: db}
		opts1.Source = src1

		m1, err := New[*testStruct](opts1, "users", "contacts", "groups", "tags")
		if err != nil {
			t.Fatalf("New(1) failed: %v", err)
		}

		db.entries.resetCounts()

		inNew := makeTestStruct("u1", "c1", "g1", "created")
		created, err := m1.New(&inNew)
		if err != nil {
			_ = m1.Close()
			t.Fatalf("New() failed: %v", err)
		}

		inPut := makeTestStruct("u2", "c2", "g2", "put-val")
		if _, err = m1.Put("custom-1", &inPut); err != nil {
			_ = m1.Close()
			t.Fatalf("Put() failed: %v", err)
		}

		if _, err = m1.Update(created.ID, func(v *testStruct) (err error) {
			v.UserID = "u1-updated"
			v.Value = "updated"
			return nil
		}); err != nil {
			_ = m1.Close()
			t.Fatalf("Update() failed: %v", err)
		}

		gets, puts, reads, writes := db.entries.counts()
		if puts != 0 || gets != 0 {
			_ = m1.Close()
			t.Fatalf("entries non-stream counts = (gets=%d, puts=%d), want (0, 0)", gets, puts)
		}

		if writes != 3 || reads != 3 {
			_ = m1.Close()
			t.Fatalf("entries stream counts = (reads=%d, writes=%d), want (3, 3)", reads, writes)
		}

		if err = m1.Close(); err != nil {
			t.Fatalf("Close(1) failed: %v", err)
		}

		// Replay Kiroku history into a fresh Mojura instance using the default backend.
		src2, err := kiroku.NewIOSource(sourceDir)
		if err != nil {
			t.Fatalf("NewIOSource(2) failed: %v", err)
		}

		opts2 := MakeOpts("stream-write", t.TempDir())
		opts2.Source = src2
		m2 := newTestDB(t, opts2, "users", "contacts", "groups", "tags")

		gotCreated, err := m2.Get(created.ID)
		if err != nil {
			t.Fatalf("replayed Get(%s) failed: %v", created.ID, err)
		}

		if gotCreated.Value != "updated" || gotCreated.UserID != "u1-updated" {
			t.Fatalf("replayed Get(%s) = %+v, want Value=updated UserID=u1-updated", created.ID, gotCreated)
		}

		gotPut, err := m2.Get("custom-1")
		if err != nil || gotPut.Value != "put-val" {
			t.Fatalf("replayed Get(custom-1) = (%+v, %v), want Value=put-val", gotPut, err)
		}

		ids, _, err := m2.GetFilteredIDs(NewFilteringOpts(filters.Match("users", "u1-updated")))
		if err != nil || !reflect.DeepEqual(ids, []string{created.ID}) {
			t.Fatalf("replayed GetFilteredIDs(u1-updated) = (%v, %v), want [%s]", ids, err, created.ID)
		}
	})

	t.Run("nil and nop BlockWriter stream directly", func(t *testing.T) {
		db := newStreamMockBackend()
		opts := MakeOpts("stream-nobw", t.TempDir())
		opts.Initializer = &mockBackendInitializer{db: db}
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		cases := []struct {
			name string
			bw   action.BlockWriter
			id   string
			val  string
		}{
			{
				name: "nil BlockWriter",
				bw:   nil,
				id:   "nil-bw-1",
				val:  "direct-nil",
			},
			{
				name: "nop BlockWriter",
				bw:   nopBW,
				id:   "nop-bw-1",
				val:  "direct-nop",
			},
		}

		for _, tt := range cases {
			t.Run(tt.name, func(t *testing.T) {
				db.entries.resetCounts()
				in := makeTestStruct("u1", "c1", "g1", tt.val)

				if err := db.Transaction(func(btxn backend.Transaction) (err error) {
					txn := makeTransaction(context.Background(), m, btxn, tt.bw)
					defer txn.teardown()
					_, err = txn.put([]byte(tt.id), &in)
					return err
				}); err != nil {
					t.Fatalf("put() failed: %v", err)
				}

				gets, puts, _, writes := db.entries.counts()
				if gets != 0 || puts != 0 || writes != 1 {
					t.Fatalf("counts = (gets=%d, puts=%d, writes=%d), want (0, 0, 1)", gets, puts, writes)
				}

				got, err := m.Get(tt.id)
				if err != nil || got.Value != tt.val {
					t.Fatalf("Get(%s) = (%+v, %v), want Value=%q", tt.id, got, err, tt.val)
				}
			})
		}
	})

	t.Run("propagates encode write and BlockWriter errors", func(t *testing.T) {
		enc := &countingStreamEncoder{newEnc: defaultNewEncoder, newDec: defaultNewDecoder}
		db := newStreamMockBackend()
		opts := MakeOpts("stream-errs", t.TempDir())
		opts.Initializer = &mockBackendInitializer{db: db}
		opts.NewEncoder = enc.NewEncoder
		opts.NewDecoder = enc.NewDecoder
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		// Encode error rolls back CurrentIndex in New.
		encodeErr := errors.New("encode boom")
		enc.encodeErr = encodeErr
		in := makeTestStruct("u1", "c1", "g1", "fail-encode")
		if _, err := m.New(&in); !errors.Is(err, encodeErr) {
			t.Fatalf("New(encodeErr) error = %v, want %v", err, encodeErr)
		}

		enc.encodeErr = nil

		// Bucket.Write error propagates cleanly.
		writeErr := errors.New("storage write boom")
		db.entries.writeErr = writeErr
		if _, err := m.Put("k-write-err", &in); !errors.Is(err, writeErr) {
			t.Fatalf("Put(writeErr) error = %v, want %v", err, writeErr)
		}

		db.entries.writeErr = nil

		// Next New after failed New still gets index 00000000.
		created, err := m.New(&in)
		if err != nil {
			t.Fatalf("New() after errors failed: %v", err)
		}

		if created.ID != "00000000" {
			t.Fatalf("created.ID = %q, want %q", created.ID, "00000000")
		}

		// Failing BlockWriter propagates error after Bucket.Write succeeds.
		bwErr := errors.New("kiroku write boom")
		if err := db.Transaction(func(btxn backend.Transaction) (err error) {
			txn := makeTransaction(context.Background(), m, btxn, &failingBlockWriter{err: bwErr})
			defer txn.teardown()
			_, err = txn.put([]byte("k-bw-err"), &in)
			return err
		}); !errors.Is(err, bwErr) {
			t.Fatalf("put(bwErr) error = %v, want %v", err, bwErr)
		}
	})
}

func Test_Stream_EncryptedAndFallback(t *testing.T) {
	t.Run("EncryptedJSONEncoder streams via Bucket.Read and Bucket.Write", func(t *testing.T) {
		enc, err := NewEncryptedJSONEncoder("0123456789abcdef")
		if err != nil {
			t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
		}

		db := newStreamMockBackend()
		opts := MakeOpts("stream-enc", t.TempDir())
		opts.Initializer = &mockBackendInitializer{db: db}
		opts.NewEncoder = enc.NewEncoder
		opts.NewDecoder = enc.NewDecoder
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		db.entries.resetCounts()

		in := makeTestStruct("u1", "c1", "g1", "secret")
		created, err := m.New(&in)
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		got, err := m.Get(created.ID)
		if err != nil || got.Value != "secret" {
			t.Fatalf("Get() = (%+v, %v), want Value=secret", got, err)
		}

		gets, puts, reads, writes := db.entries.counts()
		if gets != 0 || puts != 0 {
			t.Fatalf("non-stream counts = (gets=%d, puts=%d), want (0, 0)", gets, puts)
		}

		if reads != 2 || writes != 1 {
			t.Fatalf("stream counts = (reads=%d, writes=%d), want (2, 1)", reads, writes)
		}
	})

	t.Run("non-streaming backend falls back to Bucket.Get and Bucket.Put using NewEncoder and NewDecoder", func(t *testing.T) {
		entriesBkt := &mockBackendBucket{
			data:       make(map[string][]byte),
			subBuckets: make(map[string]backend.Bucket),
		}
		relsBkt := &mockBackendBucket{
			subBuckets: map[string]backend.Bucket{
				"users":    &mockBackendBucket{data: make(map[string][]byte), subBuckets: make(map[string]backend.Bucket)},
				"contacts": &mockBackendBucket{data: make(map[string][]byte), subBuckets: make(map[string]backend.Bucket)},
				"groups":   &mockBackendBucket{data: make(map[string][]byte), subBuckets: make(map[string]backend.Bucket)},
				"tags":     &mockBackendBucket{data: make(map[string][]byte), subBuckets: make(map[string]backend.Bucket)},
			},
		}
		btxn := &mockBackendTxn{
			buckets: map[string]backend.Bucket{
				string(entriesBktKey):       entriesBkt,
				string(relationshipsBktKey): relsBkt,
				string(lookupsBktKey):       &mockBackendBucket{data: make(map[string][]byte)},
				string(metaBktKey):          &mockBackendBucket{data: make(map[string][]byte)},
			},
		}

		enc := &countingStreamEncoder{newEnc: defaultNewEncoder, newDec: defaultNewDecoder}
		opts := MakeOpts("stream-fallback-bkt", t.TempDir())
		opts.Initializer = &mockBackendInitializer{db: &mockBackend{txn: btxn}}
		opts.NewEncoder = enc.NewEncoder
		opts.NewDecoder = enc.NewDecoder
		m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

		in := makeTestStruct("u1", "c1", "g1", "plain")
		created, err := m.New(&in)
		if err != nil {
			t.Fatalf("New() failed: %v", err)
		}

		got, err := m.Get(created.ID)
		if err != nil || got.Value != "plain" {
			t.Fatalf("Get() = (%+v, %v), want Value=plain", got, err)
		}

		if enc.encodeCalls != 1 || enc.decodeCalls != 1 {
			t.Fatalf("encoder/decoder calls = (encode=%d, decode=%d), want (1, 1)", enc.encodeCalls, enc.decodeCalls)
		}
	})
}

func Test_Stream_And_Transaction_ErrorPaths(t *testing.T) {
	opts := MakeOpts("stream-txn-errors", t.TempDir())
	m := newTestDB(t, opts, "users", "contacts", "groups", "tags")

	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	// 1. Cancelled context in get, getBytes, and streamEntry.
	canceledTxn := makeTransaction(canceledCtx, m, &mockBackendTxn{}, nil)
	if _, err := canceledTxn.get([]byte("k1")); !errors.Is(err, context.Canceled) {
		t.Fatalf("get(canceled) err = %v, want context.Canceled", err)
	}

	if _, err := canceledTxn.getBytes([]byte("k1")); !errors.Is(err, context.Canceled) {
		t.Fatalf("getBytes(canceled) err = %v, want context.Canceled", err)
	}

	in := makeTestStruct("u1", "c1", "g1", "v1")
	if err := canceledTxn.streamEntry(newStreamMockBucket(), []byte("k1"), &in); !errors.Is(err, context.Canceled) {
		t.Fatalf("streamEntry(canceled) err = %v, want context.Canceled", err)
	}

	// 2. getEntryFromBytes unmarshal error on non-streaming bucket.
	badBkt := &mockBackendBucket{
		data: map[string][]byte{"bad": []byte("{bad-json")},
	}
	nonStreamTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
		buckets: map[string]backend.Bucket{string(entriesBktKey): badBkt},
	}, nil)
	if _, err := nonStreamTxn.get([]byte("bad")); err == nil || errors.Is(err, ErrEntryNotFound) {
		t.Fatalf("getEntryFromBytes(bad json) err = %v, want unmarshal error", err)
	}

	// 3. edit getEntriesBucket error (context canceled during fn) and streaming updateRelationships error.
	editCtx, editCancel := context.WithCancel(context.Background())
	editCancelTxn := makeTransaction(editCtx, m, &mockBackendTxn{
		buckets: map[string]backend.Bucket{
			string(entriesBktKey): newStreamMockBucket(),
		},
	}, nil)
	if _, err := editCancelTxn.edit([]byte("k1"), func(_ *testStruct) (*testStruct, error) {
		editCancel()
		return &in, nil
	}, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("edit(canceled before getEntriesBucket) err = %v, want context.Canceled", err)
	}

	relErrTxn := makeTransaction(context.Background(), m, &mockBackendTxn{
		buckets: map[string]backend.Bucket{
			string(entriesBktKey): newStreamMockBucket(),
		},
	}, nil)
	if _, err := relErrTxn.edit([]byte("k1"), func(_ *testStruct) (*testStruct, error) {
		return &in, nil
	}, true); err == nil || !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("edit(streaming rel error) err = %v, want ErrNotInitialized", err)
	}
}
