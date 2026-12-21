package mojura

// Entry supplies the Value metadata methods and empty base relationships.
// Embed it by value in a concrete type and declare indexes with `mojura:"rel:<bucket>"`
// struct tags, by overriding GetRelationships, or by combining both in hybrid mode.
type Entry struct {
	// ID is the storage key, assigned by New or Put.
	ID string `json:"id"`
	// CreatedAt is the creation time in Unix seconds; writes fill it only when zero.
	CreatedAt int64 `json:"createdAt"`
	// UpdatedAt is refreshed to Unix seconds on writes, including history replay.
	UpdatedAt int64 `json:"updatedAt"`
}

// GetID returns the entry ID.
func (e *Entry) GetID() (id string) {
	return e.ID
}

// GetCreatedAt returns the creation timestamp in Unix seconds.
func (e *Entry) GetCreatedAt() (createdAt int64) {
	return e.CreatedAt
}

// GetUpdatedAt returns the update timestamp in Unix seconds.
func (e *Entry) GetUpdatedAt() (updatedAt int64) {
	return e.UpdatedAt
}

// GetRelationshipIDs returns an empty string.
// Deprecated: This method is now deprecated. The method has been kept and the signature
// has been changed to ensure previous use of this method would be easily caught by
// the compiler. If this method was removed, the fear is that the prior use of the
// unused method would still continue (since the interface would still technically match).
func (e *Entry) GetRelationshipIDs() (deprecated string) {
	return ""
}

// GetRelationships returns empty base relationships for types that rely solely
// on `mojura:"rel:<bucket>"` struct tags or have no indexed relationships.
// Override it on the embedding type for zero-reflection or computed keys, or
// to combine computed slots with struct-tagged fields in hybrid mode.
func (e *Entry) GetRelationships() (r Relationships) {
	return nil
}

// SetID sets the entry ID.
func (e *Entry) SetID(id string) {
	e.ID = id
}

// SetCreatedAt sets the creation timestamp in Unix seconds.
func (e *Entry) SetCreatedAt(createdAt int64) {
	e.CreatedAt = createdAt
}

// SetUpdatedAt sets the update timestamp in Unix seconds.
func (e *Entry) SetUpdatedAt(updatedAt int64) {
	e.UpdatedAt = updatedAt
}
