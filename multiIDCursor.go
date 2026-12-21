package mojura

var _ IDCursor = &multiIDCursor[*Entry]{}

func newMultiIDCursor[T Value](txn *Transaction[T], fs []Filter) (mp *multiIDCursor[T], err error) {
	var m multiIDCursor[T]
	if len(fs) == 0 {
		return nil, ErrEmptyFilters
	}

	fcs := make([]filterCursor, 0, len(fs))
	for _, f := range fs {
		var fc filterCursor
		if fc, err = newFilterCursor(txn, f); err != nil {
			for _, initialized := range fcs {
				initialized.teardown()
			}

			return nil, err
		}

		fcs = append(fcs, fc)
	}

	m.txn = txn
	m.primary = fcs[0]
	if len(fs) > 1 {
		m.secondary = fcs[1:]
	}

	return &m, nil
}

type multiIDCursor[T Value] struct {
	txn *Transaction[T]

	primary   filterCursor
	secondary []filterCursor
}

func (c *multiIDCursor[T]) isDone() (err error) {
	if c == nil || c.txn == nil || c.txn.cc == nil {
		return ErrIsClosed
	}

	return c.txn.cc.isDone()
}

func (c *multiIDCursor[T]) teardown() {
	if c.primary != nil {
		c.primary.teardown()
		c.primary = nil
	}

	for _, secondary := range c.secondary {
		if secondary != nil {
			secondary.teardown()
		}
	}

	c.secondary = nil
	c.txn = nil
}

func (c *multiIDCursor[T]) getCurrentRelationshipID() (relationshipID string) {
	return c.primary.getCurrentRelationshipID()
}

func (c *multiIDCursor[T]) isForwardMatch(entryID []byte) (isMatch bool, err error) {
	for _, secondary := range c.secondary {
		if isMatch, err = secondary.HasForward(entryID); err != nil {
			return false, err
		}

		if !isMatch {
			return false, nil
		}
	}

	return true, nil
}

func (c *multiIDCursor[T]) isReverseMatch(entryID []byte) (isMatch bool, err error) {
	for _, secondary := range c.secondary {
		if isMatch, err = secondary.HasReverse(entryID); err != nil {
			return false, err
		}

		if !isMatch {
			return false, nil
		}
	}

	return true, nil
}

func (c *multiIDCursor[T]) nextUntilMatch(entryID []byte) (matchEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		isMatch, err = c.isForwardMatch(entryID)
		switch {
		case err != nil:
			return nil, err
		case isMatch:
			return entryID, nil
		default:
			entryID, err = c.primary.Next()
		}
	}

	return nil, err
}

func (c *multiIDCursor[T]) prevUntilMatch(entryID []byte) (matchEntryID []byte, err error) {
	var isMatch bool
	for err == nil {
		isMatch, err = c.isReverseMatch(entryID)
		switch {
		case err != nil:
			return nil, err
		case isMatch:
			return entryID, nil
		default:
			entryID, err = c.primary.Prev()
		}
	}

	return nil, err
}

func (c *multiIDCursor[T]) seek(seekID []byte) (entryID []byte, err error) {
	var relationshipKey []byte
	relationshipKey, seekID = splitSeekID(seekID)
	if entryID, err = c.primary.SeekForward(relationshipKey, seekID); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

func (c *multiIDCursor[T]) seekReverse(seekID []byte) (entryID []byte, err error) {
	var relationshipKey []byte
	relationshipKey, seekID = splitSeekID(seekID)
	if entryID, err = c.primary.SeekReverse(relationshipKey, seekID); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

func (c *multiIDCursor[T]) first() (entryID []byte, err error) {
	if entryID, err = c.primary.First(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

func (c *multiIDCursor[T]) next() (entryID []byte, err error) {
	if entryID, err = c.primary.Next(); err != nil {
		return nil, err
	}

	return c.nextUntilMatch(entryID)
}

func (c *multiIDCursor[T]) prev() (entryID []byte, err error) {
	if entryID, err = c.primary.Prev(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

func (c *multiIDCursor[T]) last() (entryID []byte, err error) {
	if entryID, err = c.primary.Last(); err != nil {
		return nil, err
	}

	return c.prevUntilMatch(entryID)
}

// Seek seeks to seekID and moves forward until a match is found.
func (c *multiIDCursor[T]) Seek(seekID string) (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.seek([]byte(seekID)); err != nil {
		return "", err
	}

	return string(eID), nil
}

// SeekReverse seeks to seekID and moves in reverse until a match is found.
func (c *multiIDCursor[T]) SeekReverse(seekID string) (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.seekReverse([]byte(seekID)); err != nil {
		return "", err
	}

	return string(eID), nil
}

// First returns the first matching entry ID.
func (c *multiIDCursor[T]) First() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.first(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Last returns the last matching entry ID.
func (c *multiIDCursor[T]) Last() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.last(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Next returns the next matching entry ID.
func (c *multiIDCursor[T]) Next() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.next(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// Prev returns the previous matching entry ID.
func (c *multiIDCursor[T]) Prev() (entryID string, err error) {
	if err = c.isDone(); err != nil {
		return "", err
	}

	var eID []byte
	if eID, err = c.prev(); err != nil {
		return "", err
	}

	return string(eID), nil
}

// HasForward reports whether entryID matches all filters when scanning forward.
func (c *multiIDCursor[T]) HasForward(entryID string) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.primary.HasForward([]byte(entryID)); !ok || err != nil {
		return false, err
	}

	for _, secondary := range c.secondary {
		if ok, err = secondary.HasForward([]byte(entryID)); !ok || err != nil {
			return false, err
		}
	}

	return true, nil
}

// HasReverse reports whether entryID matches all filters when scanning in reverse.
func (c *multiIDCursor[T]) HasReverse(entryID string) (ok bool, err error) {
	if err = c.isDone(); err != nil {
		return false, err
	}

	if ok, err = c.primary.HasReverse([]byte(entryID)); !ok || err != nil {
		return false, err
	}

	for _, secondary := range c.secondary {
		if ok, err = secondary.HasReverse([]byte(entryID)); !ok || err != nil {
			return false, err
		}
	}

	return true, nil
}
