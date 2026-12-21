package mojura

// MakeReadWrapper exposes read convenience methods on m without owning its lifetime.
func MakeReadWrapper[T Value](m *Mojura[T]) (r ReadWrapper[T]) {
	r.m = m
	return r
}

// ReadWrapper delegates read convenience methods to its underlying database.
type ReadWrapper[T Value] struct {
	m *Mojura[T]
}

// Exists reports whether an entry is stored at entryID.
func (r *ReadWrapper[T]) Exists(entryID string) (exists bool, err error) {
	if r == nil || r.m == nil {
		return false, ErrIsClosed
	}

	return r.m.Exists(entryID)
}

// Get returns the entry for entryID.
func (r *ReadWrapper[T]) Get(entryID string) (val T, err error) {
	if r == nil || r.m == nil {
		return val, ErrIsClosed
	}

	return r.m.Get(entryID)
}

// GetFiltered returns entries matching o and a continuation token.
func (r *ReadWrapper[T]) GetFiltered(o *FilteringOpts) (filtered []T, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", ErrIsClosed
	}

	return r.m.GetFiltered(o)
}

// GetFilteredIDs returns entry IDs matching o and a continuation token.
func (r *ReadWrapper[T]) GetFilteredIDs(o *FilteringOpts) (filtered []string, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", ErrIsClosed
	}

	return r.m.GetFilteredIDs(o)
}

// AppendFiltered appends entries matching o to in and returns a continuation token.
func (r *ReadWrapper[T]) AppendFiltered(in []T, o *FilteringOpts) (filtered []T, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", ErrIsClosed
	}

	return r.m.AppendFiltered(in, o)
}

// AppendFilteredIDs appends entry IDs matching o to in and returns a continuation token.
func (r *ReadWrapper[T]) AppendFilteredIDs(in []string, o *FilteringOpts) (filtered []string, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", ErrIsClosed
	}

	return r.m.AppendFilteredIDs(in, o)
}

// GetFirst gets the first entry which matches the provided filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (r *ReadWrapper[T]) GetFirst(o *FilteringOpts) (val T, err error) {
	if r == nil || r.m == nil {
		return val, ErrIsClosed
	}

	return r.m.GetFirst(o)
}

// GetLast gets the last entry which matches the provided filters.
// Nil options default to &FilteringOpts{}. It returns ErrEntryNotFound if no match is found.
func (r *ReadWrapper[T]) GetLast(o *FilteringOpts) (val T, err error) {
	if r == nil || r.m == nil {
		return val, ErrIsClosed
	}

	return r.m.GetLast(o)
}

// ForEach iterates through entries matching o.
func (r *ReadWrapper[T]) ForEach(fn ForEachFn[T], o *FilteringOpts) (err error) {
	if r == nil || r.m == nil {
		return ErrIsClosed
	}

	return r.m.ForEach(fn, o)
}

// ForEachID iterates through entry IDs matching o.
func (r *ReadWrapper[T]) ForEachID(fn ForEachIDFn, o *FilteringOpts) (err error) {
	if r == nil || r.m == nil {
		return ErrIsClosed
	}

	return r.m.ForEachID(fn, o)
}
