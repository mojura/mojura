package mojura

import "fmt"

// Relationships contains one positional slot per key passed to New.
type Relationships []Relationship

// Append adds one relationship slot containing the supplied IDs, including an empty slot.
func (r *Relationships) Append(relationshipIDs ...string) {
	*r = append(*r, relationshipIDs)
}

// Relationship contains the indexed IDs for one relationship key.
type Relationship []string

// Has will note if a relationship has a particular relationship ID
func (r Relationship) Has(relationshipID string) (has bool) {
	for _, id := range r {
		if id == relationshipID {
			return true
		}
	}

	return false
}

func (r Relationship) delta(old Relationship, onAdd, onRemove RelationshipFn) (err error) {
	if err = r.addNew(old, onAdd); err != nil {
		return fmt.Errorf("error setting relationship <%s>: %w", old, err)
	}

	if err = r.removeOld(old, onRemove); err != nil {
		return fmt.Errorf("error unsetting relationship <%s>: %w", old, err)
	}

	return nil
}

func (r Relationship) addNew(old Relationship, onAdd RelationshipFn) (err error) {
	for _, id := range r {
		if old.Has(id) {
			continue
		}

		if err = onAdd([]byte(id)); err != nil {
			return err
		}
	}

	return nil
}

func (r Relationship) removeOld(old Relationship, onRemove RelationshipFn) (err error) {
	for _, id := range old {
		if r.Has(id) {
			continue
		}

		if err = onRemove([]byte(id)); err != nil {
			return err
		}
	}

	return nil
}

// RelationshipFn is called for relationship comparison funcs
type RelationshipFn func(relationshipID []byte) error
