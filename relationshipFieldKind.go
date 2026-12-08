package mojura

const (
	relationshipFieldString relationshipFieldKind = iota
	relationshipFieldStringPtr
	relationshipFieldStringSlice
)

// relationshipFieldKind identifies the reflect extraction strategy for a tagged struct field.
type relationshipFieldKind uint8
