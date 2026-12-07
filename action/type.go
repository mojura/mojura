package action

import "fmt"

const (
	// TypeUnset represents an unset block type.
	TypeUnset Type = iota
	// TypeWrite represents a write action block.
	TypeWrite
	// TypeDelete represents a delete action block.
	TypeDelete
	// TypeComment represents a comment block.
	TypeComment
)

// Type identifies a history action kind.
type Type uint8

// Validate ensures the type is a supported action kind.
func (t Type) Validate() (err error) {
	switch t {
	case TypeWrite, TypeDelete, TypeComment:
		return nil

	default:
		return fmt.Errorf("invalid type, <%d> is not supported", t)
	}
}

// String returns the action name, or "invalid" for unknown types.
func (t Type) String() (out string) {
	switch t {
	case TypeUnset:
		return "unset"
	case TypeWrite:
		return "write"
	case TypeDelete:
		return "delete"
	case TypeComment:
		return "comment"

	default:
		return "invalid"
	}
}
