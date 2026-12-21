package mojura

// ForEachFn is called for each entry during iteration.
type ForEachFn[T Value] func(entryID string, value T) error

// ForEachIDFn is called for each entry ID during iteration.
type ForEachIDFn func(entryID string) error
