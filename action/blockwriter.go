package action

// BlockWriter accepts an encoded history action block.
// Implementations must not retain value after Write returns.
type BlockWriter interface {
	Write(value []byte) error
}
