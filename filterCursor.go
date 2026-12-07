package mojura

import (
	"fmt"

	"github.com/mojura/mojura/filters"
)

func newFilterCursor[T Value](txn *Transaction[T], f Filter) (fc filterCursor, err error) {
	switch n := f.(type) {
	case *filters.MatchFilter:
		if n == nil {
			return nil, fmt.Errorf("invalid filter: nil %T", n)
		}

		return newMatchCursor(txn, n)
	case *filters.InverseMatchFilter:
		if n == nil {
			return nil, fmt.Errorf("invalid filter: nil %T", n)
		}

		return newInverseMatchCursor(txn, n)
	case *filters.ComparisonFilter:
		if n == nil {
			return nil, fmt.Errorf("invalid filter: nil %T", n)
		}

		return newComparisonCursor(txn, n)
	default:
		return nil, fmt.Errorf("filter of %T is not supported", n)
	}
}

type filterCursor interface {
	SeekForward(relationshipKey, seekID []byte) (entryID []byte, err error)
	SeekReverse(relationshipKey, seekID []byte) (entryID []byte, err error)

	First() (entryID []byte, err error)
	Last() (entryID []byte, err error)
	Next() (entryID []byte, err error)
	Prev() (entryID []byte, err error)

	HasForward(entryID []byte) (ok bool, err error)
	HasReverse(entryID []byte) (ok bool, err error)

	getCurrentRelationshipID() (relationshipID string)
	teardown()
}
