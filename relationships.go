package mojura

import "fmt"

// Relationships contains one positional slot per resolved relationship bucket,
// ordered by explicit New keys followed by any auto-discovered `mojura:"rel:<bucket>"`
// struct-tag buckets.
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
		return fmt.Errorf("error setting relationship <%s>: %w", r, err)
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

// RelationshipFn handles a relationship ID during relationship delta updates.
type RelationshipFn func(relationshipID []byte) error
