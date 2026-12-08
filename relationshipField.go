package mojura

import "reflect"

func makeRelationshipField(kind relationshipFieldKind, bucketIdx, index0 int, index []int) (f relationshipField) {
	f.kind = kind
	f.bucketIdx = bucketIdx
	f.slot = bucketIdx
	f.index0 = index0
	f.index = index
	return f
}

// relationshipField stores the precompiled field path and target slot for one tagged struct field.
type relationshipField struct {
	kind      relationshipFieldKind
	bucketIdx int
	slot      int
	index0    int
	index     []int
}

func (f *relationshipField) extract(v reflect.Value, dst Relationships) {
	var (
		fv reflect.Value
		ok bool
	)

	switch len(f.index) {
	case 0:
		fv = v.Field(f.index0)
	default:
		if fv, ok = fieldByIndexSafe(v, f.index); !ok {
			return
		}
	}

	switch f.kind {
	case relationshipFieldString:
		appendRelationshipID(dst, f.slot, fv.String())
	case relationshipFieldStringPtr:
		if !fv.IsNil() {
			appendRelationshipID(dst, f.slot, fv.Elem().String())
		}
	case relationshipFieldStringSlice:
		appendRelationshipSlice(dst, f.slot, fv)
	}
}
