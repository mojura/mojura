package mojura

var nopC filterCursor = &nopCursor{}

type nopCursor struct{}

// SeekForward returns Break.
func (c *nopCursor) SeekForward(relationshipID, seekID []byte) (entryID []byte, err error) {
	return c.seek(seekID)
}

// SeekReverse returns Break.
func (c *nopCursor) SeekReverse(relationshipID, seekID []byte) (entryID []byte, err error) {
	return c.seek(seekID)
}

// First returns Break.
func (c *nopCursor) First() (entryID []byte, err error) {
	return nil, Break
}

// Last returns Break.
func (c *nopCursor) Last() (entryID []byte, err error) {
	return nil, Break
}

// Next returns Break.
func (c *nopCursor) Next() (entryID []byte, err error) {
	return nil, Break
}

// Prev returns Break.
func (c *nopCursor) Prev() (entryID []byte, err error) {
	return nil, Break
}

// HasForward reports false.
func (c *nopCursor) HasForward(entryID []byte) (ok bool, err error) {
	return false, nil
}

// HasReverse reports false.
func (c *nopCursor) HasReverse(entryID []byte) (ok bool, err error) {
	return false, nil
}

func (c *nopCursor) teardown() {
}

func (c *nopCursor) seek(id []byte) (entryID []byte, err error) {
	return nil, Break
}

func (c *nopCursor) getCurrentRelationshipID() (relationshipID string) {
	return ""
}
