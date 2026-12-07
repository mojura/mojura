package mojura

import (
	"bytes"

	"github.com/gdbu/errors"
	"github.com/mojura/backend"
	"github.com/mojura/mojura/filters"
)

var (
	_ filterCursor = &matchCursor[*Entry]{}
)

func newMatchCursor[T Value](txn *Transaction[T], f *filters.MatchFilter) (c filterCursor, err error) {
	var parentBkt backend.Bucket
	if parentBkt, err = txn.getRelationshipBucket([]byte(f.RelationshipKey)); err != nil {
		return nil, err
	}

	var match matchCursor[T]
	bkt := parentBkt.GetBucket([]byte(f.RelationshipID))
	if bkt == nil {
		return nopC, nil
	}

	match.txn = txn
	match.cur = bkt.Cursor()
	return &match, nil
}

type matchCursor[T Value] struct {
	txn *Transaction[T]
	cur backend.Cursor
}

func (c *matchCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil {
		return errors.ErrIsClosed
	}

	return c.txn.cc.isDone()
}

func (c *matchCursor[T]) seek(id []byte) (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	entryID, _ = c.cur.Seek(id)
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

func (c *matchCursor[T]) has(entryID []byte) (ok bool, err error) {
	// Get the first key matching entryID (will get next key if entryID does not exist)
	firstKey, _ := c.cur.Seek(entryID)
	if firstKey == nil {
		return false, nil
	}

	// If the first key matches the entry ID, we have a match
	return bytes.Equal(entryID, firstKey), nil
}

func (c *matchCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return ""
}

// SeekForward will seek the provided ID
func (c *matchCursor[T]) SeekForward(relationshipID, seekID []byte) (entryID []byte, err error) {
	return c.seek(seekID)
}

// SeekReverse will seek the provided ID
func (c *matchCursor[T]) SeekReverse(relationshipID, seekID []byte) (entryID []byte, err error) {
	return c.seek(seekID)
}

// First will return the first entry
func (c *matchCursor[T]) First() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	entryID, _ = c.cur.First()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

// Last will return the last entry
func (c *matchCursor[T]) Last() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	entryID, _ = c.cur.Last()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

// Next will return the next entry
func (c *matchCursor[T]) Next() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	entryID, _ = c.cur.Next()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

// Prev will return the previous entry
func (c *matchCursor[T]) Prev() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	entryID, _ = c.cur.Prev()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

// HasForward will determine if an entry exists in a forward direction
func (c *matchCursor[T]) HasForward(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	return c.has(entryID)
}

// HasReverse will determine if an entry exists in a reverse direction
func (c *matchCursor[T]) HasReverse(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	return c.has(entryID)
}

func (c *matchCursor[T]) teardown() {
	c.txn = nil
	c.cur = nil
}
