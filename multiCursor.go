package mojura

import "github.com/gdbu/errors"

var _ Cursor[*Entry] = &multiCursor[*Entry]{}

func newMultiCursor[T Value](txn *Transaction[T], fs []Filter) (c Cursor[T], err error) {
	var m multiCursor[T]
	if m.mid, err = newMultiIDCursor(txn, fs); err != nil {
		return nil, err
	}

	m.txn = txn
	return &m, nil
}

type multiCursor[T Value] struct {
	txn *Transaction[T]
	mid *multiIDCursor[T]
}

func (c *multiCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil || c.mid == nil {
		return errors.ErrIsClosed
	}

	return c.txn.cc.isDone()
}

// Seek will seek to the provided ID.
func (c *multiCursor[T]) Seek(seekID string) (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.seek([]byte(seekID)); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// SeekReverse will seek the provided ID and move reverse until match
func (c *multiCursor[T]) SeekReverse(seekID string) (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.seekReverse([]byte(seekID)); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// First will return the first entry
func (c *multiCursor[T]) First() (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.first(); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// Last will return the last entry
func (c *multiCursor[T]) Last() (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.last(); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// Next will return the next entry
func (c *multiCursor[T]) Next() (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.next(); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// Prev will return the previous entry
func (c *multiCursor[T]) Prev() (val T, err error) {
	if err = c.isDone(); err != nil {
		return val, err
	}

	var entryID []byte
	if entryID, err = c.mid.prev(); err != nil {
		return val, err
	}

	return c.get(entryID)
}

// HasForward will determine if an entry exists in a forward direction
func (c *multiCursor[T]) HasForward(entryID string) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	return c.mid.HasForward(entryID)
}

// HasReverse will determine if an entry exists in a reverse direction
func (c *multiCursor[T]) HasReverse(entryID string) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	return c.mid.HasReverse(entryID)
}

func (c *multiCursor[T]) get(entryID []byte) (val T, err error) {
	var bs []byte
	// Attempt to get and associate bytes to value
	if bs, err = c.txn.getBytes(entryID); err != nil {
		return val, err
	}

	// Set value from bytes
	return c.txn.m.newValueFromBytes(bs)
}

func (c *multiCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return c.mid.getCurrentRelationshipID()
}

func (c *multiCursor[T]) teardown() {
	if c.mid != nil {
		c.mid.teardown()
		c.mid = nil
	}

	c.txn = nil
}
