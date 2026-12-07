package mojura

func getIDIteratorFunc(c IDCursor, reverse bool) (fn idIteratorFn) {
	switch reverse {
	case true:
		// Current request is a reverse-direction cursor, return cursor.Prev (decrementing)
		return c.Prev
	default:
		// Current request is a forward-direction cursor, return cursor.Next (incrementing)
		return c.Next
	}
}

type idIteratorFn func() (entryID string, err error)

func getIteratorFunc[T Value](c Cursor[T], reverse bool) (fn iteratorFn[T]) {
	switch reverse {
	case true:
		// Current request is a reverse-direction cursor, return cursor.Prev (decrementing)
		return c.Prev
	default:
		// Current request is a forward-direction cursor, return cursor.Next (incrementing)
		return c.Next
	}
}

type iteratorFn[T Value] func() (val T, err error)
