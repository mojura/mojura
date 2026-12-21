package mojura

import (
	"bytes"
	"errors"

	"github.com/mojura/backend"
	"github.com/mojura/mojura/filters"
)

var _ filterCursor = &comparisonCursor[*Entry]{}

func newComparisonCursor[T Value](txn *Transaction[T], f *filters.ComparisonFilter) (fc filterCursor, err error) {
	if len(f.RelationshipKey) == 0 {
		return newBaseComparisonCursor(txn, f)
	}

	return newKeyComparisonCursor(txn, f)
}

func newKeyComparisonCursor[T Value](txn *Transaction[T], f *filters.ComparisonFilter) (cur *comparisonCursor[T], err error) {
	var c comparisonCursor[T]
	if c.parent, err = txn.getRelationshipBucket([]byte(f.RelationshipKey)); err != nil {
		return nil, err
	}

	c.txn = txn
	c.bktCur = c.parent.Cursor()
	c.isMatch = f.Comparison
	if c.isMatch == nil {
		c.isMatch = func(string) (bool, error) { return true, nil }
	}

	c.rangeStart = []byte(f.RangeStart)
	c.rangeEnd = []byte(f.RangeEnd)
	return &c, nil
}

type comparisonCursor[T Value] struct {
	txn *Transaction[T]

	parent backend.Bucket
	bktCur backend.Cursor
	cur    backend.Cursor

	rangeStart            []byte
	rangeEnd              []byte
	currentRelationshipID []byte

	isMatch filters.ComparisonFn
}

func (c *comparisonCursor[T]) rangeStartCheck() (ok bool) {
	if len(c.rangeStart) == 0 {
		return true
	}

	return bytes.Compare(c.rangeStart, c.currentRelationshipID) != 1
}

func (c *comparisonCursor[T]) rangeEndCheck() (ok bool) {
	if len(c.rangeEnd) == 0 {
		return true
	}

	return bytes.Compare(c.rangeEnd, c.currentRelationshipID) != -1
}

func (c *comparisonCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return string(c.currentRelationshipID)
}

func (c *comparisonCursor[T]) next() (entryID []byte, err error) {
	if c.cur == nil {
		return nil, Break
	}

	// Set next entry ID
	entryID, _ = c.cur.Next()

	// While entry ID is unset
	for entryID == nil {
		// Set next cursor
		if err = c.setNextCursor(); err != nil {
			return nil, err
		}

		if !c.rangeEndCheck() {
			return nil, Break
		}

		// Set entry ID as the first entry of the current cursor
		entryID, _ = c.cur.First()
	}

	// Ensure the current relationship ID is within range
	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	return entryID, nil
}

func (c *comparisonCursor[T]) nextBucket() (bktKey []byte, err error) {
	fn := c.bktCur.Next
	if c.cur == nil {
		fn = c.bktCur.First
	}

	if bktKey, _ = fn(); bktKey == nil {
		return nil, Break
	}

	return bktKey, nil
}

func (c *comparisonCursor[T]) setNextCursor() (err error) {
	var bktKey []byte
	if bktKey, err = c.nextBucket(); err != nil {
		c.cur = nil
		c.currentRelationshipID = nil
		return err
	}

	var bkt backend.Bucket
	if bkt = c.parent.GetBucket(bktKey); bkt == nil {
		c.cur = nil
		c.currentRelationshipID = nil
		return Break
	}

	c.currentRelationshipID = bytes.Clone(bktKey)
	c.cur = bkt.Cursor()
	return nil
}

func (c *comparisonCursor[T]) nextUntilMatch(entryID []byte) (matchingEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		if err = c.isDone(); err != nil {
			return nil, err
		}

		// This []byte -> string conversion should be non-existent after the compiler pass
		isMatch, err = c.isMatch(string(c.currentRelationshipID))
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

func (c *comparisonCursor[T]) prev() (entryID []byte, err error) {
	if c.cur == nil {
		return nil, Break
	}

	// Set previous entry ID
	entryID, _ = c.cur.Prev()

	// While entry ID is unset
	for entryID == nil {
		// Set previous cursor
		if err = c.setPrevCursor(); err != nil {
			return nil, err
		}

		if !c.rangeStartCheck() {
			return nil, Break
		}

		// Set entry ID as the last entry of the current cursor
		entryID, _ = c.cur.Last()
	}

	// Ensure the current relationship ID is within range
	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	return entryID, nil
}

func (c *comparisonCursor[T]) prevBucket() (bktKey []byte, err error) {
	fn := c.bktCur.Prev
	if c.cur == nil {
		fn = c.bktCur.Last
	}

	if bktKey, _ = fn(); bktKey == nil {
		return nil, Break
	}

	return bktKey, nil
}

func (c *comparisonCursor[T]) setPrevCursor() (err error) {
	var bktKey []byte
	if bktKey, err = c.prevBucket(); err != nil {
		c.cur = nil
		c.currentRelationshipID = nil
		return err
	}

	var bkt backend.Bucket
	if bkt = c.parent.GetBucket(bktKey); bkt == nil {
		c.cur = nil
		c.currentRelationshipID = nil
		return Break
	}

	c.currentRelationshipID = bytes.Clone(bktKey)
	c.cur = bkt.Cursor()
	return nil
}

func (c *comparisonCursor[T]) prevUntilMatch(entryID []byte) (matchingEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		if err = c.isDone(); err != nil {
			return nil, err
		}

		// This []byte -> string conversion should be non-existent after the compiler pass
		isMatch, err = c.isMatch(string(c.currentRelationshipID))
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

func (c *comparisonCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil {
		return ErrIsClosed
	}

	return c.txn.cc.isDone()
}

func (c *comparisonCursor[T]) teardown() {
	c.txn = nil
	c.parent = nil
	c.bktCur = nil
	c.cur = nil
	c.currentRelationshipID = nil
	c.isMatch = nil
}

func (c *comparisonCursor[T]) firstBktKey() (bktKey []byte, err error) {
	if bktKey = c.rangeStart; len(bktKey) > 0 {
		return bktKey, nil
	}

	if bktKey, _ = c.bktCur.First(); bktKey == nil {
		return nil, Break
	}

	return bktKey, nil
}

func (c *comparisonCursor[T]) first() (entryID []byte, err error) {
	var bktKey []byte
	if bktKey, err = c.firstBktKey(); err != nil {
		return nil, err
	}

	if err = c.setCursor(bktKey); err != nil {
		return nil, err
	}

	if !c.rangeEndCheck() {
		return nil, Break
	}

	entryID, _ = c.cur.First()
	for entryID == nil {
		if err = c.setNextCursor(); err != nil {
			return nil, err
		}

		if !c.rangeEndCheck() {
			return nil, Break
		}

		entryID, _ = c.cur.First()
	}

	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	return entryID, nil
}

func (c *comparisonCursor[T]) lastBktKey() (bktKey []byte, err error) {
	if len(c.rangeEnd) > 0 {
		if bktKey, _ = c.bktCur.Seek(c.rangeEnd); bktKey == nil {
			if bktKey, _ = c.bktCur.Last(); bktKey == nil {
				return nil, Break
			}

			return bktKey, nil
		}

		if bytes.Compare(bktKey, c.rangeEnd) > 0 {
			if bktKey, _ = c.bktCur.Prev(); bktKey == nil {
				return nil, Break
			}
		}

		return bktKey, nil
	}

	if bktKey, _ = c.bktCur.Last(); bktKey == nil {
		return nil, Break
	}

	return bktKey, nil
}

func (c *comparisonCursor[T]) last() (entryID []byte, err error) {
	var bktKey []byte
	if bktKey, err = c.lastBktKey(); err != nil {
		return nil, err
	}

	if err = c.setCursor(bktKey); err != nil {
		return nil, err
	}

	if !c.rangeStartCheck() {
		return nil, Break
	}

	entryID, _ = c.cur.Last()
	for entryID == nil {
		if err = c.setPrevCursor(); err != nil {
			return nil, err
		}

		if !c.rangeStartCheck() {
			return nil, Break
		}

		entryID, _ = c.cur.Last()
	}

	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	return entryID, nil
}

func (c *comparisonCursor[T]) setCursor(relationshipID []byte) (err error) {
	if c.cur != nil && bytes.Equal(relationshipID, c.currentRelationshipID) {
		return nil
	}

	bktKey, _ := c.bktCur.Seek(relationshipID)
	if bktKey == nil {
		return Break
	}

	bkt := c.parent.GetBucket(bktKey)
	if bkt == nil {
		return Break
	}

	c.cur = bkt.Cursor()
	c.currentRelationshipID = bytes.Clone(bktKey)
	return nil
}

func (c *comparisonCursor[T]) hasForward(entryID []byte) (ok bool, err error) {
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

func (c *comparisonCursor[T]) hasReverse(entryID []byte) (ok bool, err error) {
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

// SeekForward seeks to relationshipID and seekID in the forward direction.
func (c *comparisonCursor[T]) SeekForward(relationshipID, seekID []byte) (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if len(c.rangeEnd) > 0 && bytes.Compare(relationshipID, c.rangeEnd) > 0 {
		return nil, Break
	}

	if len(c.rangeStart) > 0 && bytes.Compare(relationshipID, c.rangeStart) < 0 {
		if entryID, err = c.first(); err != nil {
			return nil, err
		}

		return c.nextUntilMatch(entryID)
	}

	if err = c.setCursor(relationshipID); err != nil {
		return nil, err
	}

	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	entryID, _ = c.cur.Seek(seekID)
	for entryID == nil {
		if err = c.setNextCursor(); err != nil {
			return nil, err
		}

		if !c.rangeEndCheck() {
			return nil, Break
		}

		entryID, _ = c.cur.First()
	}

	return c.nextUntilMatch(entryID)
}

// SeekReverse seeks to relationshipID and seekID in the reverse direction.
func (c *comparisonCursor[T]) SeekReverse(relationshipID, seekID []byte) (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if len(c.rangeStart) > 0 && bytes.Compare(relationshipID, c.rangeStart) < 0 {
		return nil, Break
	}

	if len(c.rangeEnd) > 0 && bytes.Compare(relationshipID, c.rangeEnd) > 0 {
		if entryID, err = c.last(); err != nil {
			return nil, err
		}

		return c.prevUntilMatch(entryID)
	}

	if err = c.setCursor(relationshipID); err != nil {
		if !errors.Is(err, Break) {
			return nil, err
		}

		if entryID, err = c.last(); err != nil {
			return nil, err
		}

		return c.prevUntilMatch(entryID)
	}

	if !c.rangeEndCheck() {
		if entryID, err = c.last(); err != nil {
			return nil, err
		}

		return c.prevUntilMatch(entryID)
	}

	if !c.rangeStartCheck() {
		return nil, Break
	}

	if entryID, _ = c.cur.Seek(seekID); entryID == nil {
		entryID, _ = c.cur.Last()
	}

	for entryID == nil {
		if err = c.setPrevCursor(); err != nil {
			return nil, err
		}

		if !c.rangeStartCheck() {
			return nil, Break
		}

		entryID, _ = c.cur.Last()
	}

	if !c.rangeStartCheck() || !c.rangeEndCheck() {
		return nil, Break
	}

	return c.prevUntilMatch(entryID)
}

// First returns the first matching entry ID.
func (c *comparisonCursor[T]) First() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.first(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

// Next returns the next matching entry ID.
func (c *comparisonCursor[T]) Next() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.next(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

// Prev returns the previous matching entry ID.
func (c *comparisonCursor[T]) Prev() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.prev(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

// Last returns the last matching entry ID.
func (c *comparisonCursor[T]) Last() (entryID []byte, err error) {
	if err = c.isDone(); err != nil {
		return nil, err
	}

	if entryID, err = c.last(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

// HasForward reports whether entryID matches when scanning forward.
func (c *comparisonCursor[T]) HasForward(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.hasForward(entryID); errors.Is(err, Break) {
		err = nil
	}

	return ok, err
}

// HasReverse reports whether entryID matches when scanning in reverse.
func (c *comparisonCursor[T]) HasReverse(entryID []byte) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.hasReverse(entryID); errors.Is(err, Break) {
		err = nil
	}

	return ok, err
}
