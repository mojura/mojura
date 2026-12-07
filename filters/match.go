package filters

// Match constructs a MatchFilter for the given relationship key and ID.
func Match(relationshipKey, relationshipID string) (out *MatchFilter) {
	var m MatchFilter
	m.RelationshipKey = relationshipKey
	m.RelationshipID = relationshipID
	return &m
}

// MatchFilter matches against a relationship key and relationship ID.
type MatchFilter struct {
	// RelationshipKey names the index to target.
	RelationshipKey string `json:"relationshipKey"`
	// RelationshipID is the indexed membership value.
	RelationshipID string `json:"relationshipID"`
}
