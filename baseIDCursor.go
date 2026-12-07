package mojura

import (
	"bytes"

	"github.com/gdbu/errors"
	"github.com/mojura/backend"
)

var _ IDCursor = &baseIDCursor[*Entry]{}

func newBaseIDCursor[T Value](txn *Transaction[T]) (c IDCursor, err error) {
	var bkt backend.Bucket
	if bkt, err = txn.getEntriesBucket(); err != nil {
		return nil, err
	}

	var b baseIDCursor[T]
	b.txn = txn
	b.cur = bkt.Cursor()
	return &b, nil
}

// baseIDCursor is an iterating structure
type baseIDCursor[T Value] struct {
	txn *Transaction[T]
	cur backend.Cursor
}

func (c *baseIDCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil {
		return errors.ErrIsClosed
	}

	return c.txn.cc.isDone()
}

func (c *baseIDCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return ""
}

func (c *baseIDCursor[T]) seek(seekID []byte) (entryID []byte, err error) {
	seekID = bytes.TrimPrefix(seekID, []byte("::"))
	entryID, _ = c.cur.Seek(seekID)
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseIDCursor[T]) seekReverse(seekID []byte) (entryID []byte, err error) {
	return c.seek(seekID)
}

// first will return the first entry
func (c *baseIDCursor[T]) first() (entryID []byte, err error) {
	entryID, _ = c.cur.First()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseIDCursor[T]) last() (entryID []byte, err error) {
	entryID, _ = c.cur.Last()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseIDCursor[T]) next() (entryID []byte, err error) {
	entryID, _ = c.cur.Next()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseIDCursor[T]) prev() (entryID []byte, err error) {
	entryID, _ = c.cur.Prev()
	if entryID == nil {
		return nil, Break
	}

	return entryID, nil
}

// Seek will seek the provided ID
func (c *baseIDCursor[T]) Seek(seekID string) (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.seek([]byte(seekID)); err != nil {
		return "", err
	}

	return string(eID), nil
}

// SeekReverse will seek the provided ID
func (c *baseIDCursor[T]) SeekReverse(seekID string) (entryID string, err error) {
	return c.Seek(seekID)
}

// First will return the first entry
func (c *baseIDCursor[T]) First() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.first(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Last will return the last entry
func (c *baseIDCursor[T]) Last() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.last(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Next will return the next entry
func (c *baseIDCursor[T]) Next() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.next(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Prev will return the previous entry
func (c *baseIDCursor[T]) Prev() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.prev(); err != nil {
		return "", err
	}

	return string(eID), nil
}

func (c *baseIDCursor[T]) teardown() {
	c.txn = nil
	c.cur = nil
}
