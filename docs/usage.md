# Using Mojura

Start with the runnable `godoc` examples in [example_test.go](../example_test.go)
(also viewable via `go doc`). This guide covers Mojura's value model, CRUD API,
filters, pagination, transactions, batching, and wrappers.

## Values and relationship indexes

`Mojura[T]` stores one Go value type per database. Prefer a concrete pointer type
such as `*User`, embedding [Entry](../entry.go) by value. `Entry` supplies ID and
timestamp accessors and the deprecated `GetRelationshipIDs() string` method still
required by [Value](../value.go). Override `GetRelationships` for indexed fields;
the deprecated method is not used for indexing.

```go
// User stores team and role memberships.
type User struct {
	mojura.Entry
	TeamID string   `json:"teamID"`
	Roles  []string `json:"roles"`
}

// GetRelationships returns team and role indexes, including empty slots.
func (u *User) GetRelationships() (relationships mojura.Relationships) {
	relationships.Append(u.TeamID)
	relationships.Append(append([]string(nil), u.Roles...)...)
	return relationships
}
```

Open that type with `mojura.New[*User](opts, "teams", "roles")`. The first slice in
`Relationships` maps to `teams`, the second to `roles`. `Append` adds one slot with
zero or more relationship IDs; it does not append IDs to the previous slot.
Always preserve the slot count and order, even for a zero value. `New` calls
`GetRelationships` on a freshly allocated value and rejects a different slot count
with `ErrInvalidNumberOfRelationships`. Later writes also reject returning more
slots than configured with `ErrInvalidNumberOfRelationships`.

Use non-empty, distinct index names and stable relationship IDs. Empty relationship
IDs are always skipped. There is no validation that a relationship ID names an
entry in another database, no automatic join, and no cascading delete. These are
application-managed secondary indexes, including many-to-many indexes such as roles.

Return fresh relationship slices, including copies of slice-valued fields. `Update`
captures the old relationships before running the callback. Aliasing the original
slices can hide in-place membership changes from the index delta calculation.

Changing index names, order, or `GetRelationships` is a schema change. Opening an
existing database creates missing index buckets but does not backfill them.
`Reindex(ctx)` deletes and rebuilds the relationship indexes from all stored values
in one backend write transaction. It blocks other writes for the full scan and
does not rewrite entries or history.

## Creating, reading, and changing entries

| Method | Behavior |
| --- | --- |
| `New(value)` | Allocates the next decimal ID, writes the entry and its indexes, and returns the supplied value. Fresh databases begin at `00000000` with the default width. |
| `Get(id)` | Decodes a value; returns `ErrEntryNotFound` for a missing ID. |
| `Exists(id)` | Returns `false` with no error when the ID is absent. |
| `Update(id, fn)` | Loads an existing value, calls `fn`, updates relationship deltas, and writes it. A missing ID returns `ErrEntryNotFound`. |
| `Put(id, value)` | Inserts or replaces the value at a non-empty ID. It is an upsert; use `Update` when existence is required. |
| `Delete(id)` | Removes an existing entry and its relationship memberships and returns the removed value. Missing entries return a wrapped `ErrEntryNotFound`. |

The same operations are available on `Transaction[T]`. `Mojura` convenience methods
open their own transactions using `context.Background()`.

`New`, `Put`, and `Update` set the stored ID and `UpdatedAt` to the current Unix time
in seconds, and fill `CreatedAt` only when the supplied value has zero creation time.
`Put` does not copy `CreatedAt` from the old entry: pass a loaded value or preserve
the creation timestamp yourself. These operations mutate their Go values; rollback
does not revert those mutations. A value returned alongside an error is not proof
that the write committed.

`Put` does not advance the generated-ID counter. Mixing explicit numeric IDs with
`New` can overwrite an entry when the counter reaches that ID. `IndexLength` is a
minimum padding width, not a maximum; lexical ordering stops matching numeric
ordering once IDs outgrow the width. Choose the ID strategy before storing data.

## Filters and ordering

Import `github.com/mojura/mojura/filters`. Only `*MatchFilter`,
`*InverseMatchFilter`, and `*ComparisonFilter` are supported by
[filterCursor.go](../filterCursor.go); the empty `Filter` interface is not a custom
filter extension mechanism.

| Constructor | Meaning |
| --- | --- |
| `filters.Match(key, id)` | Exact indexed membership. An unknown index key returns `ErrRelationshipNotFound`; an absent ID in an existing index yields no matches. |
| `filters.InverseMatch(key, id)` | As the first filter, traverses other ID buckets in that index. As a secondary filter, rejects entries in the excluded bucket. See semantics below. |
| `filters.Comparison(key, fn)` | Calls `fn` on relationship IDs; an empty key compares entry IDs instead. A nil callback matches all IDs. |
| `filters.ComparisonWithRange(key, start, end, fn)` | Adds inclusive lexical traversal bounds to a comparison; empty endpoints are unbounded. |
| `filters.LessThan`, `LessThanOrEqualTo`, `GreaterThan`, `GreaterThanOrEqualTo` | Lexicographic string comparisons with corresponding traversal bounds. |
| `filters.Range(key, start, end)` | Inclusive lexical bounds with an always-true predicate; empty endpoints are unbounded. |

All comparisons are lexicographic string/byte comparisons, not numeric or date
parsing. For example, `"10" < "2"`. Use consistently sortable encodings (such as
zero-padded integers or RFC3339 UTC timestamps) for indexed numbers and dates.

Multiple filters intersect (AND). The first filter supplies the traversal order;
later filters check membership. With no filters, entries follow backend key order.
Exact-match traversal orders by entry ID. Comparison and inverse-match traversals
order by relationship ID and then entry ID. An entry with multiple matching
relationship IDs can appear more than once; results are not deduplicated.

**`InverseMatch` position semantics:** An inverse filter used as the first filter
does not produce the complement of all database entries. It traverses other
relationship-ID buckets in that index, so it omits entries with no indexed value
for that key and can include an entry that has both the excluded ID and another ID.
As a secondary filter, it checks absence in the excluded bucket directly, so filter
order affects results for absent or multi-valued memberships. When strict set
complement semantics are needed, scan the intended universe with `ForEach` and
apply the predicate explicitly.

## Collecting results and pagination

Create options with `mojura.NewFilteringOpts(filters...)`; it sets `Limit: -1`.

| Option | Behavior |
| --- | --- |
| `Filters` | Empty means all entries; otherwise intersects the provided filters. |
| `Limit` | Negative means unlimited; positive caps newly collected results; zero returns no new results. Ignored by `ForEach`, `ForEachID`, `GetFirst`, and `GetLast`. |
| `Reverse` | Reverses collection/iteration. `GetFirst` always goes forward; `GetLast` always goes backward. |
| `LastID` | Resumes after a cursor position using the same filters and direction. Accepts composite tokens returned by collection methods; unfiltered queries also accept raw entry IDs. |

`GetFiltered` returns values plus `lastID`; `GetFilteredIDs` returns IDs plus the
same kind of token. `GetFilteredIDs` still decodes values internally; use
`ForEachID` or a transaction's `IDCursor` to traverse IDs without decoding values.
`AppendFiltered` and `AppendFilteredIDs` append to an input slice and apply `Limit`
to newly appended items (returning `in` unchanged when `Limit == 0`).

All collection, iteration, and `GetFirst`/`GetLast` methods accept `nil` options.
`GetFirst` and `GetLast` return `ErrEntryNotFound` when no match exists.

```go
query := mojura.NewFilteringOpts(filters.Match("teams", "team_1"))
query.Limit = 50
for {
	var (
		users  []*User
		lastID string
		err    error
	)
	if users, lastID, err = db.GetFiltered(query); err != nil {
		return err
	}

	for _, user := range users {
		fmt.Println(user.ID)
	}

	if lastID == "" {
		break
	}

	query.LastID = lastID
}
```

A continuation token is produced whenever `Limit` is reached, even if that was the
final entry; a subsequent page can be empty. Tokens encode `relationshipID::entryID`
(with an empty relationship prefix for unfiltered queries). Preserve the returned
token across pages and avoid `::` in relationship IDs used for pagination because
the delimiter is not escaped. Each call opens a new transaction, so concurrent
writes or deletes can alter later pages; deleting the resume entry can skip a result.

## Iteration, cursors, and transactions

`ForEach(fn, opts)` passes `(entryID, value)`; `ForEachID(fn, opts)` passes the ID.
Return `mojura.Break` directly for successful early termination. Other errors
propagate. Low-level cursor exhaustion also returns `Break`.

`db.Cursor(fn, filters...)` exposes a value cursor inside a read transaction.
`txn.Cursor(filters...)` and `txn.IDCursor(filters...)` expose transaction-scoped
cursors. Use `First`/`Last`, `Next`/`Prev`, and `Seek`/`SeekReverse`, handling
`Break` on exhaustion. Unfiltered seeks accept raw entry IDs or `::entryID` tokens;
filtered seeks use `relationshipID::entryID` tokens. `SeekReverse` on unfiltered
and exact-match cursors uses forward backend seek internally, so do not assume
floor-seek behavior for missing IDs. Cursors cannot be implemented outside the
package because their interfaces include unexported methods.

For related writes, use `db.Transaction(ctx, fn)` and return every operation error
from the callback. For a consistent read snapshot, use `db.ReadTransaction(ctx, fn)`:

```go
err = db.Transaction(ctx, func(txn *mojura.Transaction[*User]) error {
	var createErr error
	if _, createErr = txn.New(&User{TeamID: "team_1"}); createErr != nil {
		return createErr
	}

	_, createErr = txn.New(&User{TeamID: "team_2"})
	return createErr
})
```

Use only the supplied transaction inside its callback. Do not open nested database
transactions, call `Close` from the callback, retain transactions or cursors
afterward, or share them between goroutines. Read transactions are for read methods
only. Context cancellation is checked by Mojura operations and cannot preempt
arbitrary user code; check `ctx` yourself during long non-Mojura work.

Backend and Kiroku history commits are separate operations. Callback errors roll
back the backend transaction, but this is not a distributed atomic-commit guarantee
across the backend, history files, and external side effects.

`Batch(ctx, fn)` groups concurrent callers into a single write transaction,
flushing when `MaxBatchCalls` is reached or `MaxBatchDuration` elapses. Panics
inside a batch callback are recovered and returned as errors. When a callback fails
and `RetryBatchFail` is enabled (the default with `MakeOpts`), earlier callbacks in
the batch are retried and later callbacks are run in a subsequent batch; otherwise
earlier callbacks receive a wrapped batch error. Callbacks used with `Batch` should
therefore be safe to retry when `RetryBatchFail` is enabled.

## Wrappers and errors

`MakeReadWrapper(db)` exposes read convenience methods. `MakeWriteWrapper(db)`
exposes `New`, `Put`, `Update`, and `Delete`. `MakeWrapper(db)` combines both by
embedding. Wrappers retain the same database pointer; they do not own its lifetime
or expose transaction, cursor, maintenance, or close methods. Calling methods on a
nil or zero-value wrapper returns `ErrIsClosed`. Read-only method exposure is an
API design aid, not an authorization mechanism.

Check errors before using returned values. Common sentinels include
`ErrEntryNotFound`, `ErrRelationshipNotFound`, `ErrInvalidNumberOfRelationships`,
`ErrEmptyEntryID`, `ErrMirrorCannotPerformWriteActions`, `ErrContextCancelled`,
`ErrIsClosed`, and `Break`. Use `errors.Is` when checking sentinels (for example,
`Delete` wraps `ErrEntryNotFound` with `%w`).
