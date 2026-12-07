package filters

// Comparison compares indexed relationship IDs, or entry IDs when relationshipKey is empty.
func Comparison(relationshipKey string, comparison ComparisonFn) (out *ComparisonFilter) {
	return ComparisonWithRange(relationshipKey, "", "", comparison)
}

// ComparisonWithRange adds inclusive lexical traversal bounds; empty endpoints
// are unbounded. Current Mojura cursors have boundary-positioning defects, so use
// Comparison with an explicit predicate when strict membership bounds are needed.
func ComparisonWithRange(relationshipKey, rangeStart, rangeEnd string, comparison ComparisonFn) (out *ComparisonFilter) {
	if comparison == nil {
		comparison = nopComparisonFn
	}

	var c ComparisonFilter
	c.RelationshipKey = relationshipKey
	c.RangeStart = rangeStart
	c.RangeEnd = rangeEnd
	c.Comparison = comparison
	return &c
}

// LessThan constructs a ComparisonFilter matching IDs lexically less than lessThan.
func LessThan(relationshipKey, lessThan string) (out *ComparisonFilter) {
	var fn ComparisonFn = func(relationshipID string) (ok bool, err error) {
		// TODO: Find clean solution to break early without importing mojura.Break
		return relationshipID < lessThan, nil
	}

	return ComparisonWithRange(relationshipKey, "", lessThan, fn)
}

// LessThanOrEqualTo constructs a ComparisonFilter matching IDs lexically less than or equal to lessThanOrEqualTo.
func LessThanOrEqualTo(relationshipKey, lessThanOrEqualTo string) (out *ComparisonFilter) {
	var fn ComparisonFn = func(relationshipID string) (ok bool, err error) {
		return relationshipID <= lessThanOrEqualTo, nil
	}

	return ComparisonWithRange(relationshipKey, "", lessThanOrEqualTo, fn)
}

// GreaterThan constructs a ComparisonFilter matching IDs lexically greater than greaterThan.
func GreaterThan(relationshipKey, greaterThan string) (out *ComparisonFilter) {
	var fn ComparisonFn = func(relationshipID string) (ok bool, err error) {
		// TODO: Find clean solution to break early without importing mojura.Break
		return relationshipID > greaterThan, nil
	}

	return ComparisonWithRange(relationshipKey, greaterThan, "", fn)
}

// GreaterThanOrEqualTo constructs a ComparisonFilter matching IDs lexically greater than or equal to greaterThanOrEqualTo.
func GreaterThanOrEqualTo(relationshipKey, greaterThanOrEqualTo string) (out *ComparisonFilter) {
	var fn ComparisonFn = func(relationshipID string) (ok bool, err error) {
		return relationshipID >= greaterThanOrEqualTo, nil
	}

	return ComparisonWithRange(relationshipKey, greaterThanOrEqualTo, "", fn)
}

// Range configures inclusive lexical bounds with an always-true predicate.
// Current Mojura cursor boundary defects can return values outside these bounds;
// use Comparison with an explicit predicate when strict bounds are required.
func Range(relationshipKey, rangeStart, rangeEnd string) (out *ComparisonFilter) {
	return ComparisonWithRange(relationshipKey, rangeStart, rangeEnd, nopComparisonFn)
}

// ComparisonFilter selects IDs using a non-nil callback and optional lexical bounds.
type ComparisonFilter struct {
	// RelationshipKey names the index to target; an empty key targets entry IDs.
	RelationshipKey string `json:"relationshipKey"`
	// Comparison tests each candidate ID and is omitted from JSON.
	// TODO: implement MQL here when available
	Comparison ComparisonFn `json:"-"`

	// RangeStart sets the optional inclusive lexical start bound; empty is unbounded.
	RangeStart string `json:"rangeStart"`
	// RangeEnd sets the optional inclusive lexical end bound; empty is unbounded.
	RangeEnd string `json:"rangeEnd"`
}

// ComparisonFn tests an indexed relationship ID (or an entry ID for an empty key).
type ComparisonFn func(relationshipID string) (ok bool, err error)
