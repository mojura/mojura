package mojura

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"sync"

	"github.com/gdbu/stopwatch"

	"github.com/mojura/backend"
	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
)

var (
	// ErrIsClosed is returned when an action is performed on a closed service.
	ErrIsClosed = errors.New("cannot perform action, service is closed")
	// ErrNotInitialized is returned when a service has not been properly initialized.
	ErrNotInitialized = errors.New("service has not been properly initialized")
	// ErrRelationshipNotFound is returned when an index key is not available.
	ErrRelationshipNotFound = errors.New("relationship was not found")
	// ErrEntryNotFound is returned when an entry is not available for the given ID.
	ErrEntryNotFound = errors.New("entry was not found")
	// ErrEndOfEntries is a legacy sentinel. Current cursors return Break on exhaustion.
	ErrEndOfEntries = errors.New("end of entries")
	// ErrInvalidNumberOfRelationships reports a mismatch between constructor keys and zero-value relationship slots.
	ErrInvalidNumberOfRelationships = errors.New("invalid number of relationships")
	// ErrInvalidRelationshipTag is returned by New when a mojura struct tag uses an unsupported directive or extra options instead of "rel:<bucket>" or "-".
	ErrInvalidRelationshipTag = errors.New("invalid relationship tag")
	// ErrUnexportedRelationshipField is returned by New when an unexported struct field carries a mojura tag.
	ErrUnexportedRelationshipField = errors.New("unexported field cannot have a mojura tag")
	// ErrEmptyRelationshipBucket is returned by New when a "rel:" struct tag specifies an empty or blank bucket name.
	ErrEmptyRelationshipBucket = errors.New("relationship bucket name cannot be empty")
	// ErrUnsupportedRelationshipFieldType is returned by New when a "rel:<bucket>" tagged field is not a string, *string, []string, or defined ~string / slice variant.
	ErrUnsupportedRelationshipFieldType = errors.New("unsupported relationship field type")
	// ErrInvalidType is a legacy sentinel with no current return path.
	ErrInvalidType = errors.New("invalid type encountered, please check generators")
	// ErrInvalidEntries is a legacy sentinel from the removed GetByRelationship API.
	ErrInvalidEntries = errors.New("invalid entries, slice expected")
	// ErrEmptyFilters is returned by internal multi-cursor construction for an empty filter list.
	// Public queries with no filters use an unfiltered cursor instead.
	ErrEmptyFilters = errors.New("invalid relationship pairs, cannot be empty")
	// ErrContextCancelled is returned when a transaction ends early from context.
	ErrContextCancelled = errors.New("context cancelled")
	// ErrInvalidBlockWriter is a legacy sentinel with no current return path.
	ErrInvalidBlockWriter = errors.New("invalid block writer, cannot be used for the requested action")
	// ErrEmptyEntryID is returned when an entry ID is empty.
	ErrEmptyEntryID = errors.New("invalid entry ID, cannot be empty")
	// ErrMirrorCannotPerformWriteActions is returned when write actions are called on a mirror.
	ErrMirrorCannotPerformWriteActions = errors.New("mirrors cannot perform write actions")
	// Break is a non-error which will cause a ForEach loop to break early.
	Break = errors.New("break!")
)

var (
	entriesBktKey       = []byte("entries")
	relationshipsBktKey = []byte("relationships")
	lookupsBktKey       = []byte("lookups")
	metaBktKey          = []byte("meta")
)

const (
	defaultSnapshotChunkMaxBlocks = 4096
	defaultSnapshotChunkMaxBytes  = 16 << 20
	snapshotBulkBatchSize         = 64
	snapshotBulkMaxWorkers        = 16
)

var errFallbackChunkedSnapshot = errors.New("fallback to chunked snapshot import")

// New opens a database for T with relationship index buckets discovered from
// `mojura:"rel:<bucket>"` struct tags, passed explicitly in relationships, or
// combined in hybrid mode.
//
// It validates opts and compiles any struct-tag relationship plan at startup,
// failing fast on invalid tags or unsupported field types. When T implements
// GetRelationships, its positional slots must match the leading explicit
// relationships keys; tag-discovered buckets are deduplicated and appended
// automatically after explicit keys. Prefer a concrete pointer type embedding
// Entry by value, create opts.Dir before calling New with the default backend,
// and close the database after successful use.
func New[T Value](opts Opts, relationships ...string) (mp *Mojura[T], err error) {
	if err = opts.Validate(); err != nil {
		return nil, err
	}

	var plan *relationshipPlan
	if plan, err = compileRelationshipPlan[T](); err != nil {
		return nil, err
	}

	if !plan.hasTags() {
		plan = nil
	}

	makeFn := makeType[T]()
	t := makeFn()

	var mergedRelationships []string
	if mergedRelationships, err = resolveRelationships(len(t.GetRelationships()), relationships, plan); err != nil {
		return nil, err
	}

	if plan != nil {
		if err = plan.bind(mergedRelationships); err != nil {
			return nil, err
		}
	}

	if opts.Logger == nil {
		opts.Logger = NewLogger()
	}

	var useDefaultJSON bool
	if opts.defaultCodec {
		_, encOK := opts.NewEncoder(io.Discard).(defaultJSONEncoder)
		_, decOK := opts.NewDecoder(bytes.NewReader(nil)).(defaultJSONDecoder)
		useDefaultJSON = encOK && decOK
	}

	mp = &Mojura[T]{
		make:           makeFn,
		out:            opts.Logger,
		opts:           &opts,
		indexFmt:       fmt.Sprintf("%s0%dd", "%", opts.IndexLength),
		relPlan:        plan,
		useDefaultJSON: useDefaultJSON,
	}
	mp.b = newBatcher(mp)

	if opts.OnLog == nil {
		opts.OnLog = func(message string) { mp.out.Info(message) }
	}

	if opts.OnError == nil {
		opts.OnError = func(err error) {
			if err != nil {
				mp.out.Error(err.Error())
			}
		}
	}

	if err = mp.init(mergedRelationships); err != nil {
		return nil, errors.Join(err, mp.closeResources())
	}

	return mp, nil
}

// Mojura stores typed values, relationship indexes, and Kiroku history.
type Mojura[T Value] struct {
	// Closed state mutex
	mux sync.RWMutex

	db  backend.Backend
	out Logger
	b   *batcher[T]

	make func() T

	p *kiroku.Producer
	c closer

	opts           *Opts
	indexFmt       string
	useDefaultJSON bool

	relationships [][]byte
	relPlan       *relationshipPlan

	snapshotChunkMaxBlocks int
	snapshotChunkMaxBytes  int

	// Closed state
	closed   bool
	dbClosed bool
}

func (m *Mojura[T]) init(relationships []string) (err error) {
	filename := path.Join(m.opts.Dir, m.opts.FullName()+".bdb")
	if m.db, err = m.opts.Initializer.New(filename); err != nil {
		return fmt.Errorf("error opening db for %s (%s): %w", m.opts.Name, m.opts.Dir, err)
	}

	// Set relationships
	m.relationships = getRelationshipsAsBytes(relationships)

	if err = m.db.Transaction(m.initBuckets); err != nil {
		return fmt.Errorf("error initializing buckets: %w", err)
	}

	switch m.opts.IsMirror {
	case true:
		return m.mirrorInitialization()
	default:
		return m.primaryInitialization()
	}
}

func (m *Mojura[T]) closeResources() (err error) {
	var (
		cErr  error
		dbErr error
	)

	if m.b != nil {
		m.b.Close()
	}

	switch {
	case m.c != nil:
		cErr = m.c.Close()
	case m.p != nil:
		cErr = m.p.Close()
	}

	m.mux.Lock()
	m.closed = true
	m.dbClosed = true
	if m.db != nil {
		dbErr = m.db.Close()
	}

	m.mux.Unlock()

	return errors.Join(cErr, dbErr)
}

func (m *Mojura[T]) initBuckets(txn backend.Transaction) (err error) {
	if _, err = txn.GetOrCreateBucket(entriesBktKey); err != nil {
		return err
	}

	if _, err = txn.GetOrCreateBucket(lookupsBktKey); err != nil {
		return err
	}

	if _, err = txn.GetOrCreateBucket(metaBktKey); err != nil {
		return err
	}

	return m.initRelationshipsBuckets(txn)
}

func (m *Mojura[T]) initRelationshipsBuckets(txn backend.Transaction) (err error) {
	var relationshipsBkt backend.Bucket
	if relationshipsBkt, err = txn.GetOrCreateBucket(relationshipsBktKey); err != nil {
		return err
	}

	for _, relationship := range m.relationships {
		if _, err = relationshipsBkt.GetOrCreateBucket(relationship); err != nil {
			return err
		}
	}

	return nil
}

func (m *Mojura[T]) primaryInitialization() (err error) {
	if m.opts.Source != nil {
		if err = kiroku.NewOneShotConsumer(m.opts.Options, m.opts.Source, m.onImport); err != nil {
			return fmt.Errorf("error running one-shot consumer: %w", err)
		}
	}

	if m.p, err = kiroku.NewProducer(m.opts.Options, m.opts.Source); err != nil {
		return fmt.Errorf("error initializing kiroku: %w", err)
	}

	m.c = m.p
	return m.buildHistory()
}

func (m *Mojura[T]) mirrorInitialization() (err error) {
	if m.opts.Source == nil {
		return nil
	}

	var c *kiroku.Consumer
	if c, err = kiroku.NewConsumer(m.opts.Options, m.opts.Source, m.onImport); err != nil {
		if c != nil {
			m.c = c
		}

		return fmt.Errorf("error initializing consumer: %w", err)
	}

	if c != nil {
		m.c = c
	}

	return nil
}

func (m *Mojura[T]) buildHistory() (err error) {
	var meta kiroku.Meta
	if meta, err = m.p.Meta(); err != nil {
		return fmt.Errorf("error getting kiroku meta: %w", err)
	}

	if meta.LastProcessedTimestamp > 0 {
		return nil
	}

	var hasEntries bool
	if err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		hasEntries, err = m.hasEntries(txn)
		return err
	}); err != nil {
		return fmt.Errorf("error checking entries: %w", err)
	}

	if !hasEntries {
		return nil
	}

	var n int64
	m.out.Info("Found populated database with an empty history file, building history file from database entries")
	if err = m.importTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		if n, err = m.dumpHistory(txn); err != nil {
			return fmt.Errorf("error encountered while dumping to history file: %w", err)
		}

		return nil
	}); err != nil {
		return fmt.Errorf("error building history: %w", err)
	}

	m.out.Info("Appended %d blocks to the history file", n)
	return nil
}

func (m *Mojura[T]) dumpHistory(txn *Transaction[T]) (n int64, err error) {
	var bkt backend.Bucket
	if bkt, err = txn.getEntriesBucket(); err != nil {
		return 0, fmt.Errorf("error getting entries bucket: %w", err)
	}

	var (
		lastIndex  uint64
		hasNumeric bool
	)

	if err = m.p.Transaction(func(ktxn *kiroku.Transaction) (err error) {
		cur := bkt.Cursor()
		aw := action.MakeWriter(ktxn)
		for key, value := cur.First(); len(key) > 0; key, value = cur.Next() {
			if err = txn.cc.isDone(); err != nil {
				return err
			}

			if err = aw.Write(key, value); err != nil {
				return err
			}

			var (
				parsed   uint64
				parseErr error
			)

			if parsed, parseErr = parseIDAsIndex(key); parseErr == nil && (!hasNumeric || parsed > lastIndex) {
				lastIndex = parsed
				hasNumeric = true
			}

			n++
		}

		return nil
	}); err != nil {
		return n, err
	}

	if hasNumeric && lastIndex+1 > txn.meta.CurrentIndex {
		txn.setIndex(lastIndex + 1)
	}

	return n, nil
}

func (m *Mojura[T]) purge(txn backend.Transaction) (err error) {
	keys := [][]byte{
		entriesBktKey,
		lookupsBktKey,
		metaBktKey,
		relationshipsBktKey,
	}

	for _, key := range keys {
		if err = txn.DeleteBucket(key); err != nil {
			return fmt.Errorf("purge bucket %q: %w", string(key), err)
		}
	}

	return m.initBuckets(txn)
}

func (m *Mojura[T]) marshal(val any) (bs []byte, err error) {
	if m.useDefaultJSON {
		return json.Marshal(val)
	}

	return marshal(m.opts.NewEncoder, val)
}

func (m *Mojura[T]) unmarshal(bs []byte, val any) (err error) {
	if m.useDefaultJSON {
		return json.Unmarshal(bs, val)
	}

	return unmarshal(m.opts.NewDecoder, bs, val)
}

func (m *Mojura[T]) newValueFromBytes(bs []byte) (val T, err error) {
	err = m.unmarshal(bs, &val)
	return val, err
}

func (m *Mojura[T]) onImport(t kiroku.Type, r *kiroku.Reader) (err error) {
	switch t {
	case kiroku.TypeSnapshot:
		err = m.importSnapshot(r)
	default:
		err = m.importTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
			return m.importReader(txn, r)
		})
	}

	if err != nil {
		return err
	}

	if m.opts.OnImport == nil {
		return nil
	}

	ar := action.MakeReader(r)
	m.opts.OnImport(t, &ar)
	return nil
}

func (m *Mojura[T]) snapshotChunkLimits() (maxBlocks, maxBytes int) {
	maxBlocks = m.snapshotChunkMaxBlocks
	if maxBlocks <= 0 {
		maxBlocks = defaultSnapshotChunkMaxBlocks
	}

	maxBytes = m.snapshotChunkMaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultSnapshotChunkMaxBytes
	}

	return maxBlocks, maxBytes
}

func (m *Mojura[T]) importSnapshot(r *kiroku.Reader) (err error) {
	if br, ok := m.db.(bulkReplacer); ok {
		if err = m.importSnapshotBulk(br, r); !errors.Is(err, errFallbackChunkedSnapshot) {
			return err
		}
	}

	return m.importSnapshotChunked(r)
}

func (m *Mojura[T]) importSnapshotBulk(br bulkReplacer, r *kiroku.Reader) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.dbClosed {
		return ErrIsClosed
	}

	rs := r.ReadSeeker()
	if _, err = rs.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("Mojura.importSnapshot(): error seeking to start: %w", err)
	}

	var (
		sw    stopwatch.Stopwatch
		count int
	)

	sw.Start()
	if err = br.BulkReplace(func(btxn backend.Transaction) (txnErr error) {
		count, txnErr = m.populateBulkSnapshot(btxn, rs)
		return txnErr
	}); err != nil {
		return err
	}

	m.out.Info("Successfully processed %d blocks in %v", count, sw.Stop())
	return nil
}

func (m *Mojura[T]) populateBulkSnapshot(btxn backend.Transaction, rs io.ReadSeeker) (count int, err error) {
	var (
		entriesBkt backend.Bucket
		metaBkt    backend.Bucket
		relBuckets []backend.Bucket
	)

	if entriesBkt, metaBkt, relBuckets, err = m.initBulkSnapshotBuckets(btxn); err != nil {
		return 0, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		workers    = snapshotBulkWorkers()
		jobs       = make(chan []kiroku.Block, workers)
		results    = make(chan bulkDecodeResult, workers)
		closerDone = make(chan struct{})
		readerWG   sync.WaitGroup
		workersWG  sync.WaitGroup
		readErr    error
	)

	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		defer close(jobs)

		rdr := enkodo.NewReader(rs)
		batch := make([]kiroku.Block, 0, snapshotBulkBatchSize)
		for {
			var (
				b         kiroku.Block
				decodeErr error
			)

			if decodeErr = rdr.Decode(&b); decodeErr != nil {
				if errors.Is(decodeErr, io.EOF) {
					break
				}

				readErr = fmt.Errorf("Mojura.importSnapshot(): error decoding block: %w", decodeErr)
				cancel()
				return
			}

			batch = append(batch, b)
			if len(batch) < snapshotBulkBatchSize {
				continue
			}

			select {
			case jobs <- batch:
				batch = make([]kiroku.Block, 0, snapshotBulkBatchSize)
			case <-ctx.Done():
				return
			}
		}

		if len(batch) > 0 {
			select {
			case jobs <- batch:
			case <-ctx.Done():
			}
		}
	}()

	workersWG.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer workersWG.Done()

			for batch := range jobs {
				if ctx.Err() != nil {
					return
				}

				res := m.decodeBulkBatch(batch)
				select {
				case results <- res:
				case <-ctx.Done():
					return
				}

				if res.err != nil {
					cancel()
					return
				}
			}
		}()
	}

	go func() {
		workersWG.Wait()
		close(results)
		close(closerDone)
	}()

	var (
		meta     metadata
		writeErr error
	)

	for res := range results {
		if res.err != nil {
			writeErr = res.err
			cancel()
			break
		}

		if writeErr = writeBulkBatch(entriesBkt, relBuckets, res.entries, &meta); writeErr != nil {
			cancel()
			break
		}

		count += len(res.entries)
	}

	readerWG.Wait()
	<-closerDone

	if writeErr != nil {
		return 0, writeErr
	}

	if readErr != nil {
		return 0, readErr
	}

	var metaBytes []byte
	if metaBytes, err = json.Marshal(meta); err != nil {
		return 0, fmt.Errorf("error marshaling metadata: %w", err)
	}

	if err = metaBkt.Put([]byte("value"), metaBytes); err != nil {
		return 0, fmt.Errorf("error saving metadata: %w", err)
	}

	return count, nil
}

func (m *Mojura[T]) initBulkSnapshotBuckets(btxn backend.Transaction) (entriesBkt, metaBkt backend.Bucket, relBuckets []backend.Bucket, err error) {
	if entriesBkt, err = btxn.GetOrCreateBucket(entriesBktKey); err != nil {
		return nil, nil, nil, fmt.Errorf("create entries bucket: %w", err)
	}

	if _, err = btxn.GetOrCreateBucket(lookupsBktKey); err != nil {
		return nil, nil, nil, fmt.Errorf("create lookups bucket: %w", err)
	}

	if metaBkt, err = btxn.GetOrCreateBucket(metaBktKey); err != nil {
		return nil, nil, nil, fmt.Errorf("create meta bucket: %w", err)
	}

	var relationshipsBkt backend.Bucket
	if relationshipsBkt, err = btxn.GetOrCreateBucket(relationshipsBktKey); err != nil {
		return nil, nil, nil, fmt.Errorf("create relationships bucket: %w", err)
	}

	relBuckets = make([]backend.Bucket, len(m.relationships))
	for i, relationship := range m.relationships {
		if relBuckets[i], err = relationshipsBkt.GetOrCreateBucket(relationship); err != nil {
			return nil, nil, nil, fmt.Errorf("create relationship bucket <%s>: %w", relationship, err)
		}
	}

	return entriesBkt, metaBkt, relBuckets, nil
}

func (m *Mojura[T]) decodeBulkBatch(batch []kiroku.Block) (res bulkDecodeResult) {
	entries := make([]bulkDecodedEntry, 0, len(batch))
	for _, b := range batch {
		var (
			a   action.Action
			err error
		)

		if err = enkodo.NewReader(bytes.NewReader(b)).Decode(&a); err != nil {
			res.err = fmt.Errorf("processBlock(): error decoding action: %w", err)
			return res
		}

		if a.Type != action.TypeWrite {
			res.err = errFallbackChunkedSnapshot
			return res
		}

		if len(a.Key) == 0 {
			res.err = fmt.Errorf("processBlock(): error putting entry <>: %w", ErrEmptyEntryID)
			return res
		}

		var val T
		if val, err = m.newValueFromBytes(a.Value); err != nil {
			res.err = fmt.Errorf("processBlock(): error getting new value from bytes: %w", err)
			return res
		}

		rels := m.getRelationships(val)
		if len(rels) > len(m.relationships) {
			res.err = fmt.Errorf("processBlock(): error putting entry <%s>: %w", string(a.Key), ErrInvalidNumberOfRelationships)
			return res
		}

		entry := bulkDecodedEntry{
			key:   a.Key,
			value: a.Value,
			rels:  rels,
		}

		if idx, parseErr := parseIDAsIndex(a.Key); parseErr == nil {
			entry.index = idx
			entry.hasIndex = true
		}

		entries = append(entries, entry)
	}

	res.entries = entries
	return res
}

func (m *Mojura[T]) importSnapshotChunked(r *kiroku.Reader) (err error) {
	var (
		sw     stopwatch.Stopwatch
		count  int
		purged bool
		done   bool
	)

	rs := r.ReadSeeker()
	if _, err = rs.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("Mojura.importSnapshot(): error seeking to start: %w", err)
	}

	maxBlocks, maxBytes := m.snapshotChunkLimits()
	rdr := enkodo.NewReader(rs)
	sw.Start()

	decodeNext := func() (b kiroku.Block, ok bool, err error) {
		if err = rdr.Decode(&b); err != nil {
			if errors.Is(err, io.EOF) {
				return nil, false, nil
			}

			return nil, false, fmt.Errorf("Mojura.importSnapshot(): error decoding block: %w", err)
		}

		return b, true, nil
	}

	for !done {
		var (
			first kiroku.Block
			ok    bool
		)

		if first, ok, err = decodeNext(); err != nil {
			return err
		}

		if !ok {
			done = true
			if purged {
				break
			}
		}

		if err = m.importTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
			if !purged {
				// Snapshot import resets entries, indexes, and metadata.
				if err = m.purge(txn.txn); err != nil {
					return err
				}

				txn.meta = metadata{}
				txn.metaUpdated = true
			}

			if !ok {
				return nil
			}

			if err = txn.processBlock(first); err != nil {
				return err
			}

			count++
			chunkBlocks := 1
			chunkBytes := len(first)
			first = nil

			for chunkBlocks < maxBlocks && chunkBytes < maxBytes {
				var (
					b    kiroku.Block
					more bool
				)

				if b, more, err = decodeNext(); err != nil {
					return err
				}

				if !more {
					done = true
					return nil
				}

				if err = txn.processBlock(b); err != nil {
					return err
				}

				count++
				chunkBlocks++
				chunkBytes += len(b)
			}

			return nil
		}); err != nil {
			return err
		}

		purged = true
	}

	m.out.Info("Successfully processed %d blocks in %v", count, sw.Stop())
	return nil
}

func (m *Mojura[T]) importReader(txn *Transaction[T], r *kiroku.Reader) (err error) {
	var (
		sw    stopwatch.Stopwatch
		count int
	)

	sw.Start()
	// Iterate through all entries from a given point within Reader
	if err = r.ForEach(0, func(b kiroku.Block) (err error) {
		count++
		return txn.processBlock(b)
	}); err != nil {
		return fmt.Errorf("Mojura.importReader(): error during r.ForEach: %w", err)
	}

	m.out.Info("Successfully processed %d blocks in %v", count, sw.Stop())
	return nil
}

func (m *Mojura[T]) transaction(fn func(backend.Transaction, action.BlockWriter) (Transaction[T], error)) (err error) {
	return m.p.Transaction(func(ktxn *kiroku.Transaction) (err error) {
		var bw action.BlockWriter = ktxn
		if m.opts.Source == nil {
			bw = nopBW
		}

		return m.db.Transaction(func(txn backend.Transaction) (err error) {
			var t Transaction[T]
			defer t.teardown()
			t, err = fn(txn, bw)
			return err
		})
	})
}

func (m *Mojura[T]) runTransaction(ctx context.Context, txn backend.Transaction, bw action.BlockWriter, fn TransactionFn[T]) (t Transaction[T], err error) {
	t = makeTransaction(ctx, m, txn, bw)
	if err = t.cc.isDone(); err != nil {
		return t, err
	}

	if bw != nil {
		// We only need to load meta for write transactions
		if err = t.loadMeta(); err != nil {
			return t, err
		}
	}

	if err = fn(&t); err != nil {
		return t, err
	}

	if err = t.cc.isDone(); err != nil {
		return t, err
	}

	if bw != nil {
		err = t.saveMeta()
	}

	return t, err
}

func (m *Mojura[T]) importTransaction(ctx context.Context, fn func(*Transaction[T]) error) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.dbClosed {
		return ErrIsClosed
	}

	return m.db.Transaction(func(txn backend.Transaction) (err error) {
		var t Transaction[T]
		defer t.teardown()
		t, err = m.runTransaction(ctx, txn, nopBW, fn)
		return err
	})
}

func (m *Mojura[T]) hasEntries(txn *Transaction[T]) (ok bool, err error) {
	var bkt backend.Bucket
	if bkt, err = txn.getEntriesBucket(); err != nil {
		return false, fmt.Errorf("error getting entries bucket: %w", err)
	}

	return hasEntries(bkt), nil
}

func (m *Mojura[T]) copyEntries(txn *Transaction[T]) (err error) {
	var bkt backend.Bucket
	if bkt, err = txn.getEntriesBucket(); err != nil {
		return fmt.Errorf("error getting entries bucket: %w", err)
	}

	writeFn := func(ss *kiroku.Snapshot) (err error) {
		aw := action.MakeWriter(ss)
		return bkt.ForEach(func(key, value []byte) (err error) {
			if err = txn.cc.isDone(); err != nil {
				return err
			}

			return aw.Write(key, value)
		})
	}

	if err = m.p.Snapshot(writeFn); err != nil {
		return fmt.Errorf("snapshot entries: %w", err)
	}

	return nil
}

func (m *Mojura[T]) reindex(txn *Transaction[T]) (err error) {
	if err = txn.cc.isDone(); err != nil {
		return err
	}

	if err = txn.txn.DeleteBucket(relationshipsBktKey); err != nil {
		return err
	}

	if err = m.initRelationshipsBuckets(txn.txn); err != nil {
		return err
	}

	fn := func(entryID string, t T) (err error) {
		return txn.setRelationships(m.getRelationships(t), []byte(entryID))
	}

	return txn.ForEach(fn, nil)
}

func (m *Mojura[T]) getRelationships(val T) (relationships Relationships) {
	relationships = val.GetRelationships()
	if m.relPlan == nil {
		return relationships
	}

	return m.relPlan.extractWithBase(val, relationships)
}

func (m *Mojura[T]) hasRelationship(relationship []byte) (ok bool) {
	for _, rel := range m.relationships {
		if bytes.Equal(rel, relationship) {
			return true
		}
	}

	return false
}

// New assigns the next generated ID and stores val and its relationship indexes.
// It mutates val's ID and timestamps. Explicit IDs written with Put do not advance
// the counter and can be overwritten by later generated IDs.
func (m *Mojura[T]) New(val T) (created T, err error) {
	err = m.Transaction(context.Background(), func(txn *Transaction[T]) (err error) {
		created, err = txn.new(val)
		return err
	})

	return created, err
}

// Exists reports whether an entry is stored at entryID.
func (m *Mojura[T]) Exists(entryID string) (exists bool, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		exists, err = txn.exists([]byte(entryID))
		return err
	})

	return exists, err
}

// Get returns the entry for entryID.
func (m *Mojura[T]) Get(entryID string) (val T, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		val, err = txn.get([]byte(entryID))
		return err
	})

	return val, err
}

// GetFiltered returns entries matching o and a continuation token.
func (m *Mojura[T]) GetFiltered(o *FilteringOpts) (filtered []T, lastID string, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		filtered, lastID, err = txn.GetFiltered(o)
		return err
	})

	return filtered, lastID, err
}

// GetFilteredIDs returns entry IDs matching o and a continuation token.
func (m *Mojura[T]) GetFilteredIDs(o *FilteringOpts) (filtered []string, lastID string, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		filtered, lastID, err = txn.GetFilteredIDs(o)
		return err
	})

	return filtered, lastID, err
}

// AppendFiltered appends entries matching o to in and returns a continuation token.
func (m *Mojura[T]) AppendFiltered(in []T, o *FilteringOpts) (filtered []T, lastID string, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		filtered, lastID, err = txn.appendFiltered(in, o)
		return err
	})

	return filtered, lastID, err
}

// AppendFilteredIDs appends entry IDs matching o to in and returns a continuation token.
func (m *Mojura[T]) AppendFilteredIDs(in []string, o *FilteringOpts) (filtered []string, lastID string, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		filtered, lastID, err = txn.appendFilteredIDs(in, o)
		return err
	})

	return filtered, lastID, err
}

// GetFirst gets the first entry which matches the provided filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (m *Mojura[T]) GetFirst(o *FilteringOpts) (val T, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		val, err = txn.getFirst(o)
		return err
	})

	return val, err
}

// GetLast gets the last entry which matches the provided filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (m *Mojura[T]) GetLast(o *FilteringOpts) (val T, err error) {
	err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		val, err = txn.getLast(o)
		return err
	})

	return val, err
}

// ForEach iterates through entries matching o.
func (m *Mojura[T]) ForEach(fn ForEachFn[T], o *FilteringOpts) (err error) {
	return m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		return txn.ForEach(fn, o)
	})
}

// ForEachID iterates through entry IDs matching o.
func (m *Mojura[T]) ForEachID(fn ForEachIDFn, o *FilteringOpts) (err error) {
	return m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		return txn.ForEachID(fn, o)
	})
}

// Cursor opens a read transaction and passes a cursor for fs to fn.
func (m *Mojura[T]) Cursor(fn func(Cursor[T]) error, fs ...Filter) (err error) {
	if err = m.ReadTransaction(context.Background(), func(txn *Transaction[T]) (err error) {
		var c Cursor[T]
		if c, err = txn.cursor(fs); err != nil {
			return err
		}

		return fn(c)
	}); errors.Is(err, Break) {
		return nil
	}

	return err
}

// Put inserts or replaces val at entryID and updates its relationship indexes.
// It mutates val's ID/timestamps and does not advance the generated-ID counter.
// Use Update when the entry must already exist.
func (m *Mojura[T]) Put(entryID string, val T) (updated T, err error) {
	err = m.Transaction(context.Background(), func(txn *Transaction[T]) (err error) {
		updated, err = txn.put([]byte(entryID), val)
		return err
	})

	return updated, err
}

// Update modifies an existing entry and updates its relationship indexes.
func (m *Mojura[T]) Update(entryID string, fn UpdateFn[T]) (updated T, err error) {
	err = m.Transaction(context.Background(), func(txn *Transaction[T]) (err error) {
		updated, err = txn.update([]byte(entryID), fn)
		return err
	})

	return updated, err
}

// Delete removes an existing entry and its relationship memberships.
func (m *Mojura[T]) Delete(entryID string) (deleted T, err error) {
	err = m.Transaction(context.Background(), func(txn *Transaction[T]) (err error) {
		deleted, err = txn.delete([]byte(entryID))
		return err
	})

	return deleted, err
}

// Transaction runs fn in a backend write transaction with Kiroku history recording.
// Return operation errors from fn to abort the backend transaction. Use only the
// supplied transaction inside fn; it must not escape or be shared by goroutines.
// Operations check ctx, but cancellation does not interrupt an arbitrary callback.
// Backend and history commits are separate and are not crash-atomic together.
func (m *Mojura[T]) Transaction(ctx context.Context, fn func(*Transaction[T]) error) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.closed {
		return ErrIsClosed
	}

	if m.opts.IsMirror {
		return ErrMirrorCannotPerformWriteActions
	}

	return m.transaction(func(txn backend.Transaction, bw action.BlockWriter) (t Transaction[T], err error) {
		return m.runTransaction(ctx, txn, bw, fn)
	})
}

// ReadTransaction runs fn with a read-only backend transaction.
// Use the transaction only during fn. Context checks occur during operations;
// cancellation does not interrupt arbitrary callback code.
func (m *Mojura[T]) ReadTransaction(ctx context.Context, fn func(*Transaction[T]) error) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.closed {
		return ErrIsClosed
	}

	return m.db.ReadTransaction(func(txn backend.Transaction) (err error) {
		var t Transaction[T]
		defer t.teardown()
		t, err = m.runTransaction(ctx, txn, nil, fn)
		return err
	})
}

// Batch groups concurrent callbacks into a write transaction.
// Callbacks may be repeated when RetryBatchFail is enabled.
func (m *Mojura[T]) Batch(ctx context.Context, fn func(*Transaction[T]) error) (err error) {
	m.mux.RLock()
	closed := m.closed
	m.mux.RUnlock()

	if closed {
		return ErrIsClosed
	}

	if m.opts.IsMirror {
		return ErrMirrorCannotPerformWriteActions
	}

	return <-m.b.Append(ctx, fn)
}

// Snapshot writes stored entry bytes to a Kiroku snapshot on a primary.
// Export to Source is handled by Kiroku and may complete after this call returns.
func (m *Mojura[T]) Snapshot(ctx context.Context) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.closed {
		return ErrIsClosed
	}

	if m.opts.IsMirror {
		return ErrMirrorCannotPerformWriteActions
	}

	return m.db.ReadTransaction(func(btxn backend.Transaction) (err error) {
		txn := makeTransaction(ctx, m, btxn, nil)
		defer txn.teardown()
		return m.copyEntries(&txn)
	})
}

// Reindex deletes and rebuilds all relationship indexes in one backend write
// transaction. It does not rewrite entries or history and is unavailable on mirrors.
func (m *Mojura[T]) Reindex(ctx context.Context) (err error) {
	m.mux.RLock()
	defer m.mux.RUnlock()

	if m.closed {
		return ErrIsClosed
	}

	if m.opts.IsMirror {
		return ErrMirrorCannotPerformWriteActions
	}

	return m.db.Transaction(func(btxn backend.Transaction) (err error) {
		txn := makeTransaction(ctx, m, btxn, nil)
		defer txn.teardown()
		return m.reindex(&txn)
	})
}

// Close cancels pending queued batches with ErrIsClosed, then closes the Kiroku
// producer or consumer and the backend. A second call returns ErrIsClosed.
func (m *Mojura[T]) Close() (err error) {
	m.mux.Lock()
	if m.closed {
		m.mux.Unlock()
		return ErrIsClosed
	}

	m.closed = true
	b := m.b
	c := m.c
	db := m.db
	m.mux.Unlock()

	if b != nil {
		b.Close()
	}

	var cErr error
	if c != nil {
		cErr = c.Close()
	}

	m.mux.Lock()
	m.dbClosed = true
	var dbErr error
	if db != nil {
		dbErr = db.Close()
	}

	m.mux.Unlock()

	return errors.Join(cErr, dbErr)
}

type closer interface {
	Close() error
}

type bulkReplacer interface {
	BulkReplace(func(backend.Transaction) error) error
}

type bulkDecodedEntry struct {
	key      []byte
	value    []byte
	rels     Relationships
	index    uint64
	hasIndex bool
}

type bulkDecodeResult struct {
	entries []bulkDecodedEntry
	err     error
}
