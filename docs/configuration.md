# Configuration, storage, and replication

Mojura is configured in Go through [Opts](../opts.go). TOML tags describe fields;
this repository does not load TOML/JSON files, read environment variables, or parse
command-line flags. Defaults and dependency behavior below match [go.mod](../go.mod):
Kiroku v1.0.1, backend v0.2.1, and the Kura adapter v1.0.4.

## Opening a database

`MakeOpts(name, dir)` sets `Name`, `Dir`, and Mojura defaults (including
`RetryBatchFail: true`). `New[T](opts, keys...)` validates a copy of the options,
fills any remaining zero-value defaults, checks the zero value's relationship
count, opens the backend, creates buckets, and initializes history/replication.
`opts.Validate()` can also be called explicitly before `New`.

Both `Name` and `Dir` are required. Create `Dir` before calling `New`; the default
Kura backend opens or creates the store directory before Kiroku initialization and
does not create its parent directory. Relative paths are resolved against the process
working directory. Use a separate directory for each primary or mirror instance.

`Namespace`, when non-empty, makes `FullName()` return `namespace_name`; otherwise
it returns `Name`. That full name is used for database/history filenames and source
prefixes. Use stable, filesystem-safe names. Primary and mirror names/namespaces
must match to share source history, while their local directories must differ.

## Mojura options and defaults

| Field | Default | Behavior |
| --- | --- | --- |
| `IndexLength` | `8` when zero | Minimum decimal padding width for generated IDs (not a maximum length). Must be non-negative. |
| `MaxBatchCalls` | `1024` when zero | Call count that triggers an immediate batch flush. Must be non-negative. |
| `MaxBatchDuration` | `10 * time.Millisecond` when zero | Maximum time from the first queued call until a batch flushes. Must be non-negative. |
| `RetryBatchFail` | `true` via `MakeOpts` (`false` for zero-value `Opts{}`) | Retries earlier callbacks in a batch when a later callback fails. |
| `IsMirror` | `false` | Runs a Kiroku consumer instead of a producer and rejects public write operations. |
| `IgnoreEmptyRelationshipKeys` | `false` (unused) | Legacy field; empty relationship IDs are always skipped. |
| `Initializer` | `kura.New()` | Implements `backend.Initializer`. The default Kura adapter uses `kura.Options{}` defaults (`SyncFull`, hot-read value checksums disabled) and store directory mode `0700`. |
| `NewEncoder` | `json.NewEncoder` adapter | Constructs an `Encoder` writing entry payloads to an `io.Writer`. Nil selects JSON when `NewDecoder` is also nil; setting only one returns `ErrEmptyEncoder` or `ErrEmptyDecoder`. |
| `NewDecoder` | `json.NewDecoder` adapter | Constructs a `Decoder` reading entry payloads from an `io.Reader`. Nil selects JSON when `NewEncoder` is also nil; setting only one returns `ErrEmptyEncoder` or `ErrEmptyDecoder`. |
| `Source` | `nil` | Optional `kiroku.Source` for exporting/importing history. A nil source does not configure a retained backup. |
| `OnImport` | `nil` | Called with the Kiroku file type and an `*action.Reader` after a successful import into the backend. |
| `Logger` | `NewLogger()` | Structured logger implementing `Info`, `Warn`, and `Error` with `(msg string, args ...any)` key/value pairs. |

`Validate` rejects negative `IndexLength`, `MaxBatchCalls`, and `MaxBatchDuration`,
fills zero-value defaults, and delegates required-field validation to Kiroku.

## Embedded Kiroku options

`Opts` embeds `kiroku.Options`; set promoted fields after calling `MakeOpts` or
provide `Options: kiroku.Options{...}` in a composite literal. Promoted fields such
as `Name` cannot be keyed directly in an `Opts{...}` literal.

| Field | Default / behavior in Kiroku v1.0.1 |
| --- | --- |
| `Name`, `Dir`, `Namespace` | Required name/directory and optional namespace, as described above. |
| `OnLog`, `OnError` | Optional Kiroku log/error callbacks; defaulted if unset. |
| `OnResume` | Optional consumer callback; invoked asynchronously on recovery after an error. |
| `Debugging` | `false`; enables additional Kiroku diagnostics. |
| `AvoidExportOnClose` | `false`; when true, the producer skips processing remaining export files during close. |
| `AvoidProcessOnClose` | Declared with TOML tag `avoid_merge_on_close`; not consulted by the pinned Kiroku version. |
| `ConsumerFileLimit` | `1000` when non-positive. Consumer queue capacity setting. |
| `ConsumerConcurrencyCount` | `1` when non-positive. Consumer scanning concurrency. |
| `ConsumerGetNextListSize` | `3 * ConsumerFileLimit` when non-positive. |
| `BatchDuration` | `10 * time.Second` when zero. Kiroku's internal batch setting (separate from `Mojura.Batch`). |
| `EndOfResultsDelay` | `10 * time.Second` when zero. Consumer delay after exhausting source results. |
| `ErrorDelay` | `30 * time.Second` when zero. Consumer retry delay after errors. |
| `RangeStart` | Zero by default; initializes the consumer history timestamp lower bound (does not filter entry `CreatedAt`). |
| `RangeEnd` | Zero means unbounded; upper bound for consumer history sync timestamps. |

## Backend and files

The default backend is `github.com/mojura-backends/kura`, using
`github.com/mojura/kura` v1.2.3. A custom backend must implement the interfaces in
`github.com/mojura/backend`: initialization, read/write transactions, nested
buckets, byte-key CRUD, and ordered cursors. Mojura relies on transactional
rollback, lexically ordered keys, forward seek behavior, and storing relationship
entry keys with nil values.

For full name `messages`, local files in `Dir` are:

| Path relative to `Dir` | Purpose |
| --- | --- |
| `messages.bdb` | Backend store directory (for the default Kura backend) or database file containing encoded entries, relationship indexes, and next-ID metadata. Custom initializers receive this path. |
| `messages.kir` | Kiroku mapped metadata. |
| `messages.<timestamp>.<type>.kir` | Kiroku temporary, chunk, or snapshot files during processing. |

Backend buckets are `entries`, `relationships`, `meta`, and `lookups`. Relationship
memberships are stored as nested `relationships / key / relationshipID / entryID`
keys. `meta/value` holds JSON with `currentIndex`. `lookups` is initialized for
compatibility and is not used by query code.

Without a `Source`, the producer still writes local history files, but processed
chunks/snapshots can be removed without export. Do not treat local working files as
a retained backup; configure a `Source` for exported history.

## Encoders

By default, `NewEncoder` and `NewDecoder` delegate to `encoding/json`'s
`json.NewEncoder` and `json.NewDecoder`. Custom [NewEncoderFunc](../encoder.go)
and [NewDecoderFunc](../decoder.go) factories match that constructor shape using
single-method `Encoder` (`Encode(v any) error`) and `Decoder`
(`Decode(v any) error`) interfaces:

```go
opts.NewEncoder = func(w io.Writer) mojura.Encoder { return json.NewEncoder(w) }
opts.NewDecoder = func(r io.Reader) mojura.Decoder { return json.NewDecoder(r) }
```

`NewDecoder` must decode into the destination passed by Mojura, including a
pointer to a generic pointer value. Both `NewEncoder` and `NewDecoder` factories
may be called concurrently (for example, up to 16 workers during bulk snapshot
import), and each constructed `Encoder` or `Decoder` instance is used for a
single `Encode` or `Decode` call. Only entry payloads use `NewEncoder` and
`NewDecoder`; entry IDs, relationship indexes, and database/history metadata are
not encoded by them. When the backend does not support streaming reads/writes,
Mojura marshals and unmarshals through internal helpers (using `json.Marshal` /
`json.Unmarshal` directly for the default JSON codec, or `NewEncoder` /
`NewDecoder` for custom codecs).

`NewEncryptedJSONEncoder(key)` returns an `*EncryptedJSONEncoder` and requires a
string containing exactly 16, 24, or 32 raw key bytes (for AES-128, AES-192, or
AES-256). It does not decode hex/base64 or derive a key from a password. Pass its
`enc.NewEncoder` and `enc.NewDecoder` methods in `Opts`. `Encode` JSON-encodes
the value and uses AES-GCM with a random nonce prepended to the ciphertext and
authentication tag before writing to the `io.Writer`.

`Decode` reads the payload from the `io.Reader`, attempts AES-GCM decryption
first, and falls back to decoding plaintext JSON if decryption fails (including
inputs shorter than the nonce). This supports migrating existing plaintext
databases, but means `Decode` does not enforce an encrypted-only read policy.

Set `opts.NewEncoder` and `opts.NewDecoder` together before `New` and keep them
compatible with all stored and source payloads. Setting only one returns
`ErrEmptyEncoder` or `ErrEmptyDecoder` from `Validate`. Switching encoders does
not rewrite existing entries or rotate keys: `Snapshot` and bulk snapshot import
preserve existing raw encoded bytes as-is, whereas chunk history replay decodes
and re-encodes each entry via `Put`. The application owns key provisioning and
retention.

## History, snapshots, and mirrors

A primary (`IsMirror: false`) with a non-nil `Source` first runs a one-shot Kiroku
consumer to catch up from existing history, then starts a producer. With a nil
source it starts the producer directly. If Kiroku has no processed-history
timestamp yet but the database already has entries, Mojura dumps those entries into
history and updates its next-ID metadata.

Configuring a filesystem source:

```go
var err error
opts := mojura.MakeOpts("messages", localDir)
opts.Source, err = kiroku.NewIOSource(archiveDir)
```

`kiroku.NewIOSource(archiveDir)` stores exported history under
`archiveDir/source/<FullName>/` and latest-snapshot pointers under
`archiveDir/source/_latestSnapshots/`. Keep the archive directory separate from
each instance's local `Dir`. Custom sources implement `kiroku.Source`; Mojura does
not close a source, so the application owns any resources it acquires.

A mirror (`IsMirror: true`) with a `Source` starts a continuing consumer. Without a
source, it opens and serves existing local data without synchronizing. Read
operations work on mirrors, while `New`, `Put`, `Update`, `Delete`, `Transaction`,
`Batch`, `Snapshot`, and `Reindex` return `ErrMirrorCannotPerformWriteActions`.
Opening a mirror still opens a writable backend and initializes buckets (it is not
a read-only backend open).

`Snapshot(ctx)` writes currently stored entry bytes to a Kiroku snapshot on a
primary; export to `Source` is handled by Kiroku and may complete after `Snapshot`
returns. `Reindex(ctx)` rebuilds local relationship indexes and does not create a
snapshot.

During history import:
- Snapshot imports purge and recreate `entries`, `relationships`, `meta`, and
  `lookups` before replaying snapshot blocks.
- Write replay decodes and stores each entry, updates relationship indexes, advances
  next-ID metadata for numeric IDs, and refreshes `UpdatedAt`.
- Delete replay removes the entry and unsets its relationship memberships.
- `OnImport` runs after the backend import commits and cannot roll it back; consume
  its `*action.Reader` during the callback rather than retaining it. Action values
  are encoded payload bytes and must be decoded with the matching encoder.

Backend and Kiroku history commits are separate operations and are not crash-atomic
together.

## Lifecycle

If `New` fails after opening resources, it closes any acquired batcher, Kiroku
producer/consumer, and backend and joins any cleanup errors with the primary error.

Close every successfully opened database after callers finish and check the
returned error. `Close` marks the database closed, cancels pending queued batch
calls with `ErrIsClosed`, closes the Kiroku producer or consumer, and then closes
the backend. A second `Close` returns `ErrIsClosed`. Wrappers do not own their
database's lifetime.
