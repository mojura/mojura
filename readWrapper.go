package mojura

import "github.com/gdbu/errors"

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
		return false, errors.ErrIsClosed
	}

	return r.m.Exists(entryID)
}

// Get will attempt to get an entry by ID
func (r *ReadWrapper[T]) Get(entryID string) (val T, err error) {
	if r == nil || r.m == nil {
		return val, errors.ErrIsClosed
	}

	return r.m.Get(entryID)
}

// GetFiltered will attempt to get the filtered entries
func (r *ReadWrapper[T]) GetFiltered(o *FilteringOpts) (filtered []T, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", errors.ErrIsClosed
	}

	return r.m.GetFiltered(o)
}

// GetFilteredIDs will attempt to get the filtered entry IDs
func (r *ReadWrapper[T]) GetFilteredIDs(o *FilteringOpts) (filtered []string, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", errors.ErrIsClosed
	}

	return r.m.GetFilteredIDs(o)
}

// AppendFiltered will attempt to append all entries associated with a set of given filters
func (r *ReadWrapper[T]) AppendFiltered(in []T, o *FilteringOpts) (filtered []T, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", errors.ErrIsClosed
	}

	return r.m.AppendFiltered(in, o)
}

// AppendFilteredIDs will attempt to append all entry IDs associated with a set of given filters
func (r *ReadWrapper[T]) AppendFilteredIDs(in []string, o *FilteringOpts) (filtered []string, lastID string, err error) {
	if r == nil || r.m == nil {
		return nil, "", errors.ErrIsClosed
	}

	return r.m.AppendFilteredIDs(in, o)
}

// GetFirst will attempt to get the first entry which matches the provided filters
// The options must be non-nil. It returns ErrEntryNotFound if no match is found.
func (r *ReadWrapper[T]) GetFirst(o *FilteringOpts) (val T, err error) {
	if r == nil || r.m == nil {
		return val, errors.ErrIsClosed
	}

	return r.m.GetFirst(o)
}

// GetLast will attempt to get the last entry which matches the provided filters
// The options must be non-nil. It returns ErrEntryNotFound if no match is found.
func (r *ReadWrapper[T]) GetLast(o *FilteringOpts) (val T, err error) {
	if r == nil || r.m == nil {
		return val, errors.ErrIsClosed
	}

	return r.m.GetLast(o)
}

// ForEach will iterate through each of the entries
func (r *ReadWrapper[T]) ForEach(fn ForEachFn[T], o *FilteringOpts) (err error) {
	if r == nil || r.m == nil {
		return errors.ErrIsClosed
	}

	return r.m.ForEach(fn, o)
}

// ForEachID will iterate through each of the entry IDs
func (r *ReadWrapper[T]) ForEachID(fn ForEachIDFn, o *FilteringOpts) (err error) {
	if r == nil || r.m == nil {
		return errors.ErrIsClosed
	}

	return r.m.ForEachID(fn, o)
}
