package mojura

import (
	"fmt"
	"reflect"
	"slices"
)

const (
	relationshipTagKey    = "mojura"
	relationshipTagPrefix = "rel:"
)

var entryType = reflect.TypeFor[Entry]()

// compileRelationshipPlan compiles a reusable relationship extraction plan for T.
func compileRelationshipPlan[T any]() (out *relationshipPlan, err error) {
	return newRelationshipPlan(reflect.TypeFor[T]())
}

func newRelationshipPlan(typ reflect.Type) (out *relationshipPlan, err error) {
	var p relationshipPlan
	if p, err = makeRelationshipPlan(typ); err != nil {
		return nil, err
	}

	return &p, nil
}

func makeRelationshipPlan(typ reflect.Type) (p relationshipPlan, err error) {
	typ = unwrapPointerType(typ)
	if typ == nil || typ.Kind() != reflect.Struct || typ == entryType {
		return p, nil
	}

	p.structType = typ
	bucketMap := make(map[string]int)
	active := make(map[reflect.Type]bool)
	if err = p.collectFields(typ, nil, "", bucketMap, active); err != nil {
		return relationshipPlan{}, err
	}

	p.numSlots = len(p.bucketNames)
	return p, nil
}

// relationshipPlan stores precompiled struct-tag metadata for O(1) slot extraction.
type relationshipPlan struct {
	structType  reflect.Type
	fields      []relationshipField
	bucketNames []string
	numSlots    int
}

func (p *relationshipPlan) collectFields(typ reflect.Type, path []int, namePrefix string, bucketMap map[string]int, active map[reflect.Type]bool) (err error) {
	if active[typ] {
		return nil
	}

	active[typ] = true
	defer delete(active, typ)

	n := typ.NumField()
	for i := 0; i < n; i++ {
		sf := typ.Field(i)
		fieldName := joinFieldName(namePrefix, sf.Name)

		tag, hasTag := sf.Tag.Lookup(relationshipTagKey)
		if hasTag {
			if !sf.IsExported() {
				return fmt.Errorf("field %s: %w", fieldName, ErrUnexportedRelationshipField)
			}

			var (
				bucket string
				ignore bool
			)

			if bucket, ignore, err = parseRelationshipTag(tag); err != nil {
				return fmt.Errorf("field %s: %w", fieldName, err)
			}

			if ignore {
				continue
			}

			var kind relationshipFieldKind
			if kind, err = classifyRelationshipField(sf.Type); err != nil {
				return fmt.Errorf("field %s: %w", fieldName, err)
			}

			bucketIdx := p.registerBucket(bucket, bucketMap)
			var field relationshipField
			switch len(path) {
			case 0:
				field = makeRelationshipField(kind, bucketIdx, i, nil)
			default:
				field = makeRelationshipField(kind, bucketIdx, 0, appendIndexPath(path, i))
			}

			p.fields = append(p.fields, field)
			continue
		}

		if !sf.Anonymous || !sf.IsExported() {
			continue
		}

		embeddedType := derefSinglePointerType(sf.Type)
		if embeddedType.Kind() != reflect.Struct || embeddedType == entryType {
			continue
		}

		if err = p.collectFields(embeddedType, appendIndexPath(path, i), fieldName, bucketMap, active); err != nil {
			return err
		}
	}

	return nil
}

func (p *relationshipPlan) registerBucket(name string, bucketMap map[string]int) (idx int) {
	var ok bool
	if idx, ok = bucketMap[name]; ok {
		return idx
	}

	idx = len(p.bucketNames)
	bucketMap[name] = idx
	p.bucketNames = append(p.bucketNames, name)
	return idx
}

func (p *relationshipPlan) hasTags() (has bool) {
	return p != nil && len(p.fields) > 0
}

func (p *relationshipPlan) buckets() (out []string) {
	if p == nil || len(p.bucketNames) == 0 {
		return nil
	}

	out = make([]string, len(p.bucketNames))
	copy(out, p.bucketNames)
	return out
}

func (p *relationshipPlan) bind(allBuckets []string) (err error) {
	if p == nil || len(p.fields) == 0 {
		return nil
	}

	mapping := make([]int, len(p.bucketNames))
	for i, bucket := range p.bucketNames {
		slot := slices.Index(allBuckets, bucket)
		if slot < 0 {
			return fmt.Errorf("relationship bucket %q missing from binding: %w", bucket, ErrRelationshipNotFound)
		}

		mapping[i] = slot
	}

	for i := range p.fields {
		p.fields[i].slot = mapping[p.fields[i].bucketIdx]
	}

	p.numSlots = len(allBuckets)
	return nil
}

func (p *relationshipPlan) extractWithBase(val any, base Relationships) (out Relationships) {
	if len(base) == 0 {
		return p.extract(val, nil)
	}

	return p.extract(val, cloneRelationships(base, p.numSlots))
}

func (p *relationshipPlan) extract(val any, dst Relationships) (out Relationships) {
	if p == nil || len(p.fields) == 0 {
		return dst
	}

	dst = p.ensureSlots(dst)
	if val == nil {
		return dst
	}

	v := reflect.ValueOf(val)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return dst
		}

		v = v.Elem()
	}

	if v.Kind() != reflect.Struct || v.Type() != p.structType {
		return dst
	}

	for i := range p.fields {
		p.fields[i].extract(v, dst)
	}

	return dst
}

func (p *relationshipPlan) ensureSlots(dst Relationships) (out Relationships) {
	if len(dst) >= p.numSlots {
		return dst
	}

	if cap(dst) >= p.numSlots {
		oldLen := len(dst)
		out = dst[:p.numSlots]
		clear(out[oldLen:])
		return out
	}

	out = make(Relationships, p.numSlots)
	copy(out, dst)
	return out
}
