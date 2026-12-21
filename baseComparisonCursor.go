package mojura

import (
	"bytes"
	"errors"

	"github.com/mojura/backend"
	"github.com/mojura/mojura/filters"
)

var _ filterCursor = &baseComparisonCursor[*Entry]{}

func newBaseComparisonCursor[T Value](txn *Transaction[T], f *filters.ComparisonFilter) (cur *baseComparisonCursor[T], err error) {
	var parent backend.Bucket
	if parent, err = txn.getEntriesBucket(); err != nil {
		return nil, err
	}

	var c baseComparisonCursor[T]
	c.cur = parent.Cursor()
	c.txn = txn
	c.isMatch = f.Comparison
	if c.isMatch == nil {
		c.isMatch = func(string) (bool, error) { return true, nil }
	}

	c.rangeStart = []byte(f.RangeStart)
	c.rangeEnd = []byte(f.RangeEnd)
	return &c, nil
}

type baseComparisonCursor[T Value] struct {
	txn *Transaction[T]

	cur backend.Cursor

	rangeStart []byte
	rangeEnd   []byte

	isMatch filters.ComparisonFn
}

func (c *baseComparisonCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil {
		return ErrIsClosed
	}

	return c.txn.cc.isDone()
}

func (c *baseComparisonCursor[T]) rangeStartCheck(entryID []byte) (ok bool) {
	if len(c.rangeStart) == 0 {
		return true
	}

	return bytes.Compare(c.rangeStart, entryID) != 1
}

func (c *baseComparisonCursor[T]) rangeEndCheck(entryID []byte) (ok bool) {
	if len(c.rangeEnd) == 0 {
		return true
	}

	return bytes.Compare(c.rangeEnd, entryID) != -1
}

func (c *baseComparisonCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return ""
}

func (c *baseComparisonCursor[T]) next() (entryID []byte, err error) {
	if c.cur == nil {
		return nil, Break
	}

	// Set next entry ID
	entryID, _ = c.cur.Next()
	switch {
	// Ensure the entry exists
	case len(entryID) == 0:
		return nil, Break
	// Ensure the entry ID is within the configured range
	case !c.rangeStartCheck(entryID) || !c.rangeEndCheck(entryID):
		return nil, Break
	}

	return entryID, nil
}

func (c *baseComparisonCursor[T]) nextUntilMatch(entryID []byte) (matchingEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		if err = c.isDone(); err != nil {
			return nil, err
		}

		// This []byte -> string conversion should be non-existent after the compiler pass
		isMatch, err = c.isMatch(string(entryID))
		switch {
		case err != nil:
			return nil, err
		case isMatch:
			return entryID, nil
		default:
			entryID, err = c.next()
		}
	}

	return nil, err
}

func (c *baseComparisonCursor[T]) prev() (entryID []byte, err error) {
	if c.cur == nil {
		return nil, Break
	}

	// Set previous entry ID
	entryID, _ = c.cur.Prev()
	switch {
	// Ensure the entry exists
	case len(entryID) == 0:
		return nil, Break
	// Ensure the entry ID is within the configured range
	case !c.rangeStartCheck(entryID) || !c.rangeEndCheck(entryID):
		return nil, Break
	}

	return entryID, nil
}

func (c *baseComparisonCursor[T]) prevUntilMatch(entryID []byte) (matchingEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		if err = c.isDone(); err != nil {
			return nil, err
		}

		// This []byte -> string conversion should be non-existent after the compiler pass
		isMatch, err = c.isMatch(string(entryID))
		switch {
		case err != nil:
			return nil, err
		case isMatch:
			return entryID, nil
		default:
			entryID, err = c.prev()
		}
	}

	return nil, err
}

func (c *baseComparisonCursor[T]) first() (entryID []byte, err error) {
	switch {
	case len(c.rangeStart) > 0:
		entryID, _ = c.cur.Seek(c.rangeStart)
	default:
		entryID, _ = c.cur.First()
	}

	if entryID == nil {
		return nil, Break
	}

	if !c.rangeEndCheck(entryID) {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseComparisonCursor[T]) last() (entryID []byte, err error) {
	switch {
	case len(c.rangeEnd) > 0:
		entryID, _ = c.cur.Seek(c.rangeEnd)
		switch {
		case entryID == nil:
			entryID, _ = c.cur.Last()
		case bytes.Compare(entryID, c.rangeEnd) > 0:
			entryID, _ = c.cur.Prev()
		}
	default:
		entryID, _ = c.cur.Last()
	}

	if entryID == nil {
		return nil, Break
	}

	if !c.rangeStartCheck(entryID) {
		return nil, Break
	}

	return entryID, nil
}

func (c *baseComparisonCursor[T]) hasForward(entryID []byte) (ok bool, err error) {
	var iteratingEntryID []byte
	if iteratingEntryID, err = c.first(); err != nil {
		return false, err
	}

	if iteratingEntryID, err = c.nextUntilMatch(iteratingEntryID); err != nil {
		return false, err
	}

	for {
		if err = c.isDone(); err != nil {
			return false, err
		}

		if bytes.Equal(entryID, iteratingEntryID) {
			return true, nil
		}

		if iteratingEntryID, err = c.next(); err != nil {
			return false, err
		}

		if iteratingEntryID, err = c.nextUntilMatch(iteratingEntryID); err != nil {
			return false, err
		}
	}
}

func (c *baseComparisonCursor[T]) hasReverse(entryID []byte) (ok bool, err error) {
	var iteratingEntryID []byte
	if iteratingEntryID, err = c.last(); err != nil {
		return false, err
	}

	if iteratingEntryID, err = c.prevUntilMatch(iteratingEntryID); err != nil {
		return false, err
	}

	for {
		if err = c.isDone(); err != nil {
			return false, err
		}

		if bytes.Equal(entryID, iteratingEntryID) {
			return true, nil
		}

		if iteratingEntryID, err = c.prev(); err != nil {
			return false, err
		}

		if iteratingEntryID, err = c.prevUntilMatch(iteratingEntryID); err != nil {
			return false, err
		}
	}
}

// SeekForward seeks to seekID in the forward direction.
func (c *baseComparisonCursor[T]) SeekForward(relationshipID, seekID []byte) (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if len(c.rangeStart) > 0 && bytes.Compare(seekID, c.rangeStart) < 0 {
		seekID = c.rangeStart
	}

	entryID, _ = c.cur.Seek(seekID)
	if entryID == nil {
		return nil, Break
	}

	if !c.rangeStartCheck(entryID) || !c.rangeEndCheck(entryID) {
		return nil, Break
	}

	return c.nextUntilMatch(entryID)
}

// SeekReverse seeks to seekID in the reverse direction.
func (c *baseComparisonCursor[T]) SeekReverse(relationshipID, seekID []byte) (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if len(c.rangeEnd) > 0 && bytes.Compare(seekID, c.rangeEnd) > 0 {
		if entryID, err = c.last(); err != nil {
			return nil, err
		}

		return c.prevUntilMatch(entryID)
	}

	entryID, _ = c.cur.Seek(seekID)
	switch {
	case entryID == nil:
		entryID, _ = c.cur.Last()
	case len(c.rangeEnd) > 0 && bytes.Compare(entryID, c.rangeEnd) > 0:
		entryID, _ = c.cur.Prev()
	}

	if entryID == nil {
		return nil, Break
	}

	if !c.rangeStartCheck(entryID) || !c.rangeEndCheck(entryID) {
		return nil, Break
	}

	return c.prevUntilMatch(entryID)
}

// First returns the first matching entry ID.
func (c *baseComparisonCursor[T]) First() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.first(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

// Next returns the next matching entry ID.
func (c *baseComparisonCursor[T]) Next() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.next(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

// Prev returns the previous matching entry ID.
func (c *baseComparisonCursor[T]) Prev() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.prev(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

// Last returns the last matching entry ID.
func (c *baseComparisonCursor[T]) Last() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.last(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

// HasForward reports whether entryID matches when scanning forward.
func (c *baseComparisonCursor[T]) HasForward(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.hasForward(entryID); errors.Is(err, Break) {
		err = nil
	}

	return ok, err
}

// HasReverse reports whether entryID matches when scanning in reverse.
func (c *baseComparisonCursor[T]) HasReverse(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.hasReverse(entryID); errors.Is(err, Break) {
		err = nil
	}

	return ok, err
}

func (c *baseComparisonCursor[T]) teardown() {
	c.cur = nil
	c.txn = nil
	c.isMatch = nil
}
