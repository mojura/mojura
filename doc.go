// Package mojura stores generic Go values with relationship indexes in a
// transactional backend. The default backend is Bolt; Kiroku handles history,
// snapshots, and optional replication sources.
//
// Embed Entry by value in a concrete type and open the database with New using
// that type's pointer. Declare indexed fields with `mojura:"rel:<bucket>"`
// struct tags for automatic bucket discovery, implement GetRelationships for
// zero-reflection or computed relationship keys, or combine both in hybrid
// mode. Create the data directory first and close each successfully opened
// database. See the repository's docs/usage.md and docs/configuration.md for
// query semantics, configuration defaults, and replication details.
package mojura
