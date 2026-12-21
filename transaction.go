package mojura

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/mojura/backend"
	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
)

type streamReader interface {
	Read(key []byte, fn func(io.ReadSeeker) error) error
}

type streamWriter interface {
	Write(key []byte, fn func(io.Writer) error) error
}

func makeTransaction[T Value](ctx context.Context, m *Mojura[T], txn backend.Transaction, bw action.BlockWriter) (t Transaction[T]) {
	t.m = m
	t.cc = newContextContainer(ctx)
	t.txn = txn
	t.bw = bw
	return t
}

// Transaction provides operations within a Mojura transaction callback.
// It and its cursors must not escape the callback or be used concurrently.
type Transaction[T Value] struct {
	m *Mojura[T]

	cc *contextContainer

	txn backend.Transaction
	bw  action.BlockWriter

	meta        metadata
	metaUpdated bool
}

func (t *Transaction[T]) getRelationshipBucket(relationship []byte) (bkt backend.Bucket, err error) {
	if err = t.cc.isDone(); err != nil {
		return nil, err
	}

	var relationshipsBkt backend.Bucket
	if relationshipsBkt = t.txn.GetBucket(relationshipsBktKey); relationshipsBkt == nil {
		return nil, ErrNotInitialized
	}

	if t.m != nil && !t.m.hasRelationship(relationship) {
		return nil, ErrRelationshipNotFound
	}

	if bkt = relationshipsBkt.GetBucket(relationship); bkt == nil {
		return nil, ErrRelationshipNotFound
	}

	return bkt, nil
}

func (t *Transaction[T]) getEntriesBucket() (bkt backend.Bucket, err error) {
	if err = t.cc.isDone(); err != nil {
		return nil, err
	}

	if bkt = t.txn.GetBucket(entriesBktKey); bkt == nil {
		return nil, ErrNotInitialized
	}

	return bkt, nil
}

func (t *Transaction[T]) getMetaBucket() (bkt backend.Bucket, err error) {
	if bkt = t.txn.GetBucket(metaBktKey); bkt == nil {
		return nil, ErrNotInitialized
	}

	return bkt, nil
}

func (t *Transaction[T]) get(entryID []byte) (val T, err error) {
	if err = t.cc.isDone(); err != nil {
		return val, err
	}

	var bkt backend.Bucket
	if bkt, err = t.getEntriesBucket(); err != nil {
		return val, err
	}

	if sr, se, ok := t.streamReaderFor(bkt); ok {
		return readStreamEntry[T](sr, se, entryID)
	}

	return t.getEntryFromBytes(bkt, entryID)
}

func (t *Transaction[T]) streamReaderFor(bkt backend.Bucket) (sr streamReader, se StreamEncoder, ok bool) {
	if sr, ok = bkt.(streamReader); !ok {
		return nil, nil, false
	}

	if se, ok = t.m.opts.Encoder.(StreamEncoder); !ok {
		return nil, nil, false
	}

	return sr, se, true
}

func (t *Transaction[T]) streamWriterFor(bkt backend.Bucket) (sw streamWriter, se StreamEncoder, ok bool) {
	if sw, ok = bkt.(streamWriter); !ok {
		return nil, nil, false
	}

	if se, ok = t.m.opts.Encoder.(StreamEncoder); !ok {
		return nil, nil, false
	}

	return sw, se, true
}

func (t *Transaction[T]) getEntryFromBytes(bkt backend.Bucket, entryID []byte) (val T, err error) {
	var bs []byte
	if bs = bkt.Get(entryID); len(bs) == 0 {
		return val, ErrEntryNotFound
	}

	if err = t.m.unmarshal(bs, &val); err != nil {
		return val, err
	}

	return val, nil
}

func (t *Transaction[T]) getBytes(entryID []byte) (bs []byte, err error) {
	if err = t.cc.isDone(); err != nil {
		return nil, err
	}

	var bkt backend.Bucket
	if bkt, err = t.getEntriesBucket(); err != nil {
		return nil, err
	}

	if bs = bkt.Get(entryID); len(bs) == 0 {
		return nil, ErrEntryNotFound
	}

	return bs, nil
}

func (t *Transaction[T]) idCursor(fs []Filter) (c IDCursor, err error) {
	if len(fs) == 0 {
		return newBaseIDCursor(t)
	}

	return newMultiIDCursor(t, fs)
}

func (t *Transaction[T]) cursor(fs []Filter) (c Cursor[T], err error) {
	if len(fs) == 0 {
		return newBaseCursor(t)
	}

	return newMultiCursor(t, fs)
}

func (t *Transaction[T]) exists(entryID []byte) (ok bool, err error) {
	if err = t.cc.isDone(); err != nil {
		return false, err
	}

	var bkt backend.Bucket
	if bkt = t.txn.GetBucket(entriesBktKey); bkt == nil {
		return false, ErrNotInitialized
	}

	bs := bkt.Get(entryID)
	return len(bs) > 0, nil
}

func (t *Transaction[T]) insertEntryBytes(entryID, bs []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	var bkt backend.Bucket
	if bkt = t.txn.GetBucket(entriesBktKey); bkt == nil {
		return ErrNotInitialized
	}

	if err = bkt.Put(entryID, bs); err != nil {
		return err
	}

	aw := action.MakeWriter(t.bw)
	return aw.Write(entryID, bs)
}

func (t *Transaction[T]) streamEntry(sw streamWriter, se StreamEncoder, entryID []byte, val T) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	if t.bw == nil || t.bw == nopBW {
		return sw.Write(entryID, func(w io.Writer) (err error) {
			return se.Encode(w, val)
		})
	}

	var buf bytes.Buffer
	if err = sw.Write(entryID, func(w io.Writer) (err error) {
		return se.Encode(io.MultiWriter(w, &buf), val)
	}); err != nil {
		return err
	}

	aw := action.MakeWriter(t.bw)
	return aw.Write(entryID, buf.Bytes())
}

func (t *Transaction[T]) deleteEntry(entryID []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	var bkt backend.Bucket
	if bkt = t.txn.GetBucket(entriesBktKey); bkt == nil {
		return ErrNotInitialized
	}

	return bkt.Delete(entryID)
}

func (t *Transaction[T]) setRelationships(relationships Relationships, entryID []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	if len(relationships) > len(t.m.relationships) {
		return ErrInvalidNumberOfRelationships
	}

	for i, relationship := range relationships {
		relationshipKey := t.m.relationships[i]
		for _, relationshipID := range relationship {
			if err = t.setRelationship(relationshipKey, []byte(relationshipID), entryID); err != nil {
				return err
			}
		}
	}

	return nil
}

func (t *Transaction[T]) setRelationship(relationship, relationshipID, entryID []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	if len(relationshipID) == 0 {
		// Unset relationship IDs can be ignored
		return nil
	}

	var relationshipBkt backend.Bucket
	if relationshipBkt, err = t.getRelationshipBucket(relationship); err != nil {
		return fmt.Errorf("error getting relationship bucket <%s>: %w", relationship, err)
	}

	var bkt backend.Bucket
	if bkt, err = relationshipBkt.GetOrCreateBucket(relationshipID); err != nil {
		return fmt.Errorf("error getting bucket for relationship ID <%s>: %w", relationshipID, err)
	}

	return bkt.Put(entryID, nil)
}

func (t *Transaction[T]) unsetRelationships(relationships Relationships, entryID []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	for i, relationship := range relationships {
		if i >= len(t.m.relationships) {
			break
		}

		relationshipKey := t.m.relationships[i]
		for _, relationshipID := range relationship {
			if err = t.unsetRelationship(relationshipKey, []byte(relationshipID), entryID); err != nil {
				return err
			}
		}
	}

	return nil
}

func (t *Transaction[T]) unsetRelationship(relationship, relationshipID, entryID []byte) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	if len(relationshipID) == 0 {
		return nil
	}

	var relationshipBkt backend.Bucket
	// Get relationship key parent bucket
	if relationshipBkt, err = t.getRelationshipBucket(relationship); err != nil {
		return err
	}

	var bkt backend.Bucket
	// Get bucket for the given relationship ID within the relationship key parent bucket
	if bkt = relationshipBkt.GetBucket(relationshipID); bkt == nil {
		return nil
	}

	// Delete entry in bucket by entry ID
	if err = bkt.Delete(entryID); err != nil {
		return err
	}

	// Check to see if relationship ID bucket has any entries left
	if hasEntries(bkt) {
		// Bucket has entries, return
		return nil
	}

	// No more entries exist for this relationship, delete bucket
	return relationshipBkt.DeleteBucket(relationshipID)
}

func (t *Transaction[T]) updateRelationships(entryID []byte, orig, new Relationships) (err error) {
	if err = t.cc.isDone(); err != nil {
		return err
	}

	if len(new) > len(t.m.relationships) {
		return ErrInvalidNumberOfRelationships
	}

	for i, relationship := range new {
		onAdd := func(relationshipID []byte) (err error) {
			return t.setRelationship(t.m.relationships[i], relationshipID, entryID)
		}

		onRemove := func(relationshipID []byte) (err error) {
			return t.unsetRelationship(t.m.relationships[i], relationshipID, entryID)
		}

		var origR Relationship
		if i < len(orig) {
			origR = orig[i]
		}

		if err = relationship.delta(origR, onAdd, onRemove); err != nil {
			return err
		}
	}

	for i := len(new); i < len(orig) && i < len(t.m.relationships); i++ {
		for _, relationshipID := range orig[i] {
			if err = t.unsetRelationship(t.m.relationships[i], []byte(relationshipID), entryID); err != nil {
				return err
			}
		}
	}

	return nil
}

// getFirst finds the first match using o (nil defaults to &FilteringOpts{}), or returns ErrEntryNotFound.
func (t *Transaction[T]) getFirst(o *FilteringOpts) (value T, err error) {
	if o == nil {
		o = &FilteringOpts{}
	}

	var cur IDCursor
	if cur, err = t.idCursor(o.Filters); err != nil {
		return value, err
	}

	var entryID string
	entryID, err = getFirstID(cur, o.LastID, false)
	switch {
	case errors.Is(err, Break):
		return value, ErrEntryNotFound
	case err != nil:
		return value, err
	}

	return t.get([]byte(entryID))
}

// getLast gets the last entry which matches the provided filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (t *Transaction[T]) getLast(o *FilteringOpts) (value T, err error) {
	if o == nil {
		o = &FilteringOpts{}
	}

	var cur IDCursor
	if cur, err = t.idCursor(o.Filters); err != nil {
		return value, err
	}

	var entryID string
	entryID, err = getFirstID(cur, o.LastID, true)
	switch {
	case errors.Is(err, Break):
		return value, ErrEntryNotFound
	case err != nil:
		return value, err
	}

	return t.get([]byte(entryID))
}

func (t *Transaction[T]) getFiltered(o *FilteringOpts) (es []T, lastID string, err error) {
	return t.appendFiltered(nil, o)
}

func (t *Transaction[T]) getFilteredIDs(o *FilteringOpts) (IDs []string, lastID string, err error) {
	return t.appendFilteredIDs(nil, o)
}

func (t *Transaction[T]) appendFiltered(in []T, o *FilteringOpts) (out []T, lastID string, err error) {
	if o == nil {
		o = defaultFilteringOpts
	}

	if o.Limit == 0 {
		return in, "", nil
	}

	var c Cursor[T]
	if c, err = t.cursor(o.Filters); err != nil {
		return nil, "", err
	}

	var count int64
	out = in
	err = t.forEachWithCursor(c, o, func(entryID string, val T) (err error) {
		out = append(out, val)
		if count++; count == o.Limit {
			lastID = joinSeekID(c.getCurrentRelationshipID(), entryID)
			return Break
		}

		return nil
	})

	return out, lastID, err
}

func (t *Transaction[T]) appendFilteredIDs(in []string, o *FilteringOpts) (out []string, lastID string, err error) {
	if o == nil {
		o = defaultFilteringOpts
	}

	if o.Limit == 0 {
		return in, "", nil
	}

	var c Cursor[T]
	if c, err = t.cursor(o.Filters); err != nil {
		return nil, "", err
	}

	var count int64
	out = in
	err = t.forEachWithCursor(c, o, func(entryID string, _ T) (err error) {
		out = append(out, entryID)
		if count++; count == o.Limit {
			lastID = joinSeekID(c.getCurrentRelationshipID(), entryID)
			return Break
		}

		return nil
	})

	return out, lastID, err
}

func (t *Transaction[T]) forEachWithCursor(c Cursor[T], o *FilteringOpts, fn ForEachFn[T]) (err error) {
	var val T
	iterator := getIteratorFunc(c, o.Reverse)
	val, err = getFirst(c, o.LastID, o.Reverse)
	for err == nil {
		if err = fn(val.GetID(), val); err != nil {
			break
		}

		val, err = iterator()
	}

	if errors.Is(err, Break) {
		return nil
	}

	return err
}

func (t *Transaction[T]) new(val T) (created T, err error) {
	if err = t.cc.isDone(); err != nil {
		return created, err
	}

	prevIndex := t.meta.CurrentIndex
	prevUpdated := t.metaUpdated
	t.setIndex(prevIndex + 1)

	// Create a padded entry ID from index value
	entryID := []byte(fmt.Sprintf(t.m.indexFmt, prevIndex))

	if created, err = t.put(entryID, val); err != nil {
		t.meta.CurrentIndex = prevIndex
		t.metaUpdated = prevUpdated
		return created, err
	}

	return created, nil
}

func (t *Transaction[T]) edit(entryID []byte, fn editFn[T], allowInsert bool) (updated T, err error) {
	if err = t.cc.isDone(); err != nil {
		return updated, err
	}

	if len(entryID) == 0 {
		return updated, ErrEmptyEntryID
	}

	var (
		orig          T
		relationships Relationships
	)

	orig, err = t.get(entryID)
	switch {
	case err == nil:
		relationships = t.m.getRelationships(orig)
	case errors.Is(err, ErrEntryNotFound) && allowInsert:
	default:
		return updated, err
	}

	var modified T
	if modified, err = fn(orig); err != nil {
		return updated, err
	}

	setEssentialValues(entryID, modified)

	var bkt backend.Bucket
	if bkt, err = t.getEntriesBucket(); err != nil {
		return updated, err
	}

	if sw, se, ok := t.streamWriterFor(bkt); ok {
		// Update relationships (if needed)
		if err = t.updateRelationships(entryID, relationships, t.m.getRelationships(modified)); err != nil {
			return updated, fmt.Errorf("error updating relationships: %w", err)
		}

		if err = t.streamEntry(sw, se, entryID, modified); err != nil {
			return updated, err
		}

		return modified, nil
	}

	var bs []byte
	if bs, err = t.m.marshal(modified); err != nil {
		return updated, err
	}

	// Update relationships (if needed)
	if err = t.updateRelationships(entryID, relationships, t.m.getRelationships(modified)); err != nil {
		return updated, fmt.Errorf("error updating relationships: %w", err)
	}

	if err = t.insertEntryBytes(entryID, bs); err != nil {
		return updated, err
	}

	return modified, nil
}

func (t *Transaction[T]) update(entryID []byte, fn UpdateFn[T]) (updated T, err error) {
	return t.edit(entryID, func(in T) (out T, err error) {
		if err = fn(in); err != nil {
			return out, err
		}

		return in, nil
	}, false)
}

func (t *Transaction[T]) put(entryID []byte, val T) (updated T, err error) {
	if err = t.cc.isDone(); err != nil {
		return updated, err
	}

	return t.edit(entryID, func(_ T) (out T, err error) { return val, nil }, true)
}

func (t *Transaction[T]) delete(entryID []byte) (deleted T, err error) {
	if err = t.cc.isDone(); err != nil {
		return deleted, err
	}

	if len(entryID) == 0 {
		return deleted, ErrEmptyEntryID
	}

	var val T
	if val, err = t.get(entryID); err != nil {
		return deleted, fmt.Errorf("error finding entry <%s>: %w", entryID, err)
	}

	if err = t.deleteEntry(entryID); err != nil {
		return deleted, fmt.Errorf("error removing entry <%s>: %w", entryID, err)
	}

	if err = t.unsetRelationships(t.m.getRelationships(val), entryID); err != nil {
		return deleted, fmt.Errorf("error unsetting relationships: %w", err)
	}

	aw := action.MakeWriter(t.bw)
	if err = aw.Delete(entryID); err != nil {
		return deleted, err
	}

	return val, nil
}

func (t *Transaction[T]) loadMeta() (err error) {
	var bkt backend.Bucket
	if bkt, err = t.getMetaBucket(); err != nil {
		return fmt.Errorf("error getting meta bucket: %w", err)
	}

	var bs []byte
	if bs = bkt.Get([]byte("value")); len(bs) == 0 {
		return nil
	}

	var meta metadata
	if err = json.Unmarshal(bs, &meta); err != nil {
		return fmt.Errorf("error unmarshaling metadata: %w", err)
	}

	t.meta = meta
	return nil
}

func (t *Transaction[T]) saveMeta() (err error) {
	if !t.metaUpdated {
		return nil
	}

	var bkt backend.Bucket
	if bkt, err = t.getMetaBucket(); err != nil {
		return fmt.Errorf("error getting meta bucket: %w", err)
	}

	var bs []byte
	if bs, err = json.Marshal(t.meta); err != nil {
		return fmt.Errorf("error marshaling metadata: %w", err)
	}

	if err = bkt.Put([]byte("value"), bs); err != nil {
		return fmt.Errorf("error saving metadata: %w", err)
	}

	return nil
}

func (t *Transaction[T]) setIndex(index uint64) {
	t.meta.CurrentIndex = index
	t.metaUpdated = true
}

func (t *Transaction[T]) processBlock(b kiroku.Block) (err error) {
	var a action.Action
	if err = enkodo.NewReader(bytes.NewReader(b)).Decode(&a); err != nil {
		return fmt.Errorf("processBlock(): error decoding action: %w", err)
	}

	switch a.Type {
	case action.TypeWrite:
		var val T
		if val, err = t.m.newValueFromBytes(a.Value); err != nil {
			return fmt.Errorf("processBlock(): error getting new value from bytes: %w", err)
		}

		var (
			idx      uint64
			parseErr error
		)

		if idx, parseErr = parseIDAsIndex(a.Key); parseErr == nil && idx >= t.meta.CurrentIndex {
			t.setIndex(idx + 1)
		}

		if _, err = t.put(a.Key, val); err != nil {
			return fmt.Errorf("processBlock(): error putting entry <%s>: %w", string(a.Key), err)
		}

		return nil
	case action.TypeDelete:
		var (
			val    T
			getErr error
		)

		val, getErr = t.get(a.Key)
		if getErr != nil && !errors.Is(getErr, ErrEntryNotFound) {
			return fmt.Errorf("processBlock(): error getting entry <%s>: %w", string(a.Key), getErr)
		}

		if err = t.deleteEntry(a.Key); err != nil {
			return fmt.Errorf("processBlock(): error deleting entry <%s>: %w", string(a.Key), err)
		}

		if getErr == nil {
			if err = t.unsetRelationships(t.m.getRelationships(val), a.Key); err != nil {
				return fmt.Errorf("processBlock(): error unsetting relationships <%s>: %w", string(a.Key), err)
			}
		}

		return nil
	}

	return nil
}

func (t *Transaction[T]) teardown() {
	if t.cc != nil {
		t.cc.Close()
	}

	t.txn = nil
	t.m = nil
}

// New assigns the next generated ID and stores val and its relationship indexes.
func (t *Transaction[T]) New(val T) (created T, err error) {
	return t.new(val)
}

// Exists reports whether an entry is stored at entryID.
func (t *Transaction[T]) Exists(entryID string) (exists bool, err error) {
	return t.exists([]byte(entryID))
}

// Get will attempt to get an entry by ID
func (t *Transaction[T]) Get(entryID string) (val T, err error) {
	return t.get([]byte(entryID))
}

// GetFiltered will attempt to get all entries associated with a set of given filters
func (t *Transaction[T]) GetFiltered(o *FilteringOpts) (es []T, lastID string, err error) {
	return t.getFiltered(o)
}

// GetFilteredIDs will attempt to get all IDs associated with a set of given filters
func (t *Transaction[T]) GetFilteredIDs(o *FilteringOpts) (ids []string, lastID string, err error) {
	return t.getFilteredIDs(o)
}

// AppendFiltered will attempt to append all entries associated with a set of given filters
func (t *Transaction[T]) AppendFiltered(in []T, o *FilteringOpts) (out []T, lastID string, err error) {
	return t.appendFiltered(in, o)
}

// AppendFilteredIDs appends matching entry IDs and returns a continuation token.
func (t *Transaction[T]) AppendFilteredIDs(in []string, o *FilteringOpts) (out []string, lastID string, err error) {
	return t.appendFilteredIDs(in, o)
}

// GetFirst gets the first entry associated with a set of given filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (t *Transaction[T]) GetFirst(o *FilteringOpts) (val T, err error) {
	return t.getFirst(o)
}

// GetLast gets the last entry associated with a set of given filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (t *Transaction[T]) GetLast(o *FilteringOpts) (val T, err error) {
	return t.getLast(o)
}

// IDCursor will return an ID iterating cursor
func (t *Transaction[T]) IDCursor(fs ...Filter) (c IDCursor, err error) {
	return t.idCursor(fs)
}

// Cursor will return an iterating cursor
func (t *Transaction[T]) Cursor(fs ...Filter) (c Cursor[T], err error) {
	return t.cursor(fs)
}

// ForEach will iterate through entries
func (t *Transaction[T]) ForEach(fn ForEachFn[T], o *FilteringOpts) (err error) {
	if o == nil {
		o = defaultFilteringOpts
	}

	var c Cursor[T]
	if c, err = t.Cursor(o.Filters...); err != nil {
		return err
	}

	iterator := getIteratorFunc(c, o.Reverse)

	var val T
	for val, err = getFirst(c, o.LastID, o.Reverse); err == nil; val, err = iterator() {
		if err = fn(val.GetID(), val); err != nil {
			break
		}
	}

	if errors.Is(err, Break) {
		return nil
	}

	return err
}

// ForEachID will iterate through entry IDs
func (t *Transaction[T]) ForEachID(fn ForEachIDFn, o *FilteringOpts) (err error) {
	if o == nil {
		o = defaultFilteringOpts
	}

	var c IDCursor
	if c, err = t.IDCursor(o.Filters...); err != nil {
		return err
	}

	iterator := getIDIteratorFunc(c, o.Reverse)
	var entryID string
	for entryID, err = getFirstID(c, o.LastID, o.Reverse); err == nil; entryID, err = iterator() {
		if err = fn(entryID); err != nil {
			break
		}
	}

	if errors.Is(err, Break) {
		return nil
	}

	return err
}

// Put inserts or replaces val at entryID and updates its relationship indexes.
// It mutates val's ID/timestamps and does not advance the generated-ID counter.
// Use Update when the entry must already exist.
func (t *Transaction[T]) Put(entryID string, val T) (inserted T, err error) {
	return t.put([]byte(entryID), val)
}

// Update modifies an existing entry and updates its relationship indexes.
func (t *Transaction[T]) Update(entryID string, fn func(T) error) (updated T, err error) {
	return t.update([]byte(entryID), fn)
}

// Delete removes an existing entry and its relationship memberships.
func (t *Transaction[T]) Delete(entryID string) (deleted T, err error) {
	return t.delete([]byte(entryID))
}

// TransactionFn represents a transaction function
type TransactionFn[T Value] func(*Transaction[T]) error
