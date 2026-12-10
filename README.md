# Mojura &emsp; [![GoDoc][GoDoc Badge]][GoDoc URL] [![Coverage][Coverage Badge]][Coverage URL] [![CI][CI Badge]][CI URL] [![Go Version][Go Version Badge]][Go Version URL] [![MIT licensed][License Badge]][License URL]

[GoDoc Badge]: https://pkg.go.dev/badge/github.com/mojura/mojura
[GoDoc URL]: https://pkg.go.dev/github.com/mojura/mojura
[Coverage Badge]: https://codecov.io/gh/mojura/mojura/branch/main/graph/badge.svg
[Coverage URL]: https://codecov.io/gh/mojura/mojura
[CI Badge]: https://github.com/mojura/mojura/actions/workflows/ci.yml/badge.svg
[CI URL]: https://github.com/mojura/mojura/actions/workflows/ci.yml
[Go Version Badge]: https://img.shields.io/badge/Go-1.27.3+-00ADD8?logo=go&logoColor=white
[Go Version URL]: go.mod
[License Badge]: https://img.shields.io/badge/license-MIT-blue.svg
[License URL]: https://github.com/mojura/mojura/blob/main/LICENCE

![Mojura billboard](billboard.webp)

Mojura is a generic Go database library with filterable relationship indexes. It
stores typed values in a transactional key/value backend, uses Kura by default,
and integrates Kiroku for history, snapshots, and replication. Relationships are
application-defined secondary indexes, including many-to-many memberships.

## Documentation

- [Usage](docs/usage.md): value types, relationships, CRUD, filtering, pagination,
  transactions, batching, and wrappers.
- [Configuration](docs/configuration.md): options and defaults, backend requirements,
  encoders, storage files, history, snapshots, and mirrors.
- [AGENTS.md](AGENTS.md): repository instructions for coding agents.
- [STYLEGUIDE.md](STYLEGUIDE.md): coding conventions for contributors and agents.

Mojura is a library, with no server, plugin system, CLI, or configuration-file
loader. It does not implement SQL joins, foreign-key enforcement, or cascading deletes.

## Requirements and installation

Use Go 1.27.3 or newer, as declared in [go.mod](go.mod). In an application with its
own Go module:

```sh
go get github.com/mojura/mojura
```

Import `github.com/mojura/mojura` for the database and
`github.com/mojura/mojura/filters` for filter constructors.

## Examples

Runnable `godoc` examples live in [example_test.go](example_test.go) and cover
opening a database, creating, reading, filtering, iterating, updating, replacing,
deleting, and checking records. Run them from the repository root:

```sh
go test -v -run Example .
```

Each example creates a fresh temporary directory and removes it after closing.

For persistent storage, create the directory first and pass it to
`mojura.MakeOpts("messages", dir)`, then open the database with
`mojura.New[*Record](opts, "owners", "tags")`. `MakeOpts` takes name first and
directory second, and applies defaults including `RetryBatchFail: true`. Close
every successfully opened database and check the returned error. The default Kura
backend opens the `<dir>/messages.bdb` store directory; Kiroku also creates metadata
and working history files. A nil `Source` does not configure a retained history backup.
See [storage configuration](docs/configuration.md#backend-and-files).

## The value and query model

Embed `mojura.Entry` by value in a concrete struct and pass its pointer type to
`mojura.New`. Declare indexed relationships directly on exported fields with
`mojura:"rel:<bucket>"` struct tags—`mojura.New` discovers the buckets
automatically without duplicating bucket names in the constructor:

```go
type UserID string

type AuditMeta struct {
	AuthorID string `mojura:"rel:authors" json:"authorID"`
}

type Message struct {
	mojura.Entry
	AuditMeta

	OwnerID  UserID   `mojura:"rel:owners" json:"ownerID"`
	OrgID    *string  `mojura:"rel:orgs" json:"orgID,omitempty"`
	Tags     []string `mojura:"rel:tags" json:"tags,omitempty"`
	Internal string   `mojura:"-" json:"internal,omitempty"`
}

db, err := mojura.New[*Message](opts)
```

Supported tagged field types are `string`, `*string`, `[]string`, defined `~string`
types (including pointers and slices of them), and fields promoted from embedded
structs. Use `mojura:"-"` to ignore a field explicitly. `mojura.New` compiles and
validates the tag plan at startup, failing fast on unexported tagged fields, empty
bucket names, unsupported field types, or malformed tags. Multiple fields may target
the same bucket, and empty relationship IDs are skipped automatically.

For zero-reflection extraction or computed relationship keys, override
`GetRelationships` on your pointer type and pass the matching positional bucket
names to `mojura.New(opts, ...)` (this must work on a zero value, including when
all relationship IDs are empty). You can also combine both in hybrid mode:
`GetRelationships` supplies the leading positional slots matching the explicit keys
passed to `mojura.New`, and tag-discovered buckets are deduplicated and appended
after them.

Query indexed records with `mojura.NewFilteringOpts` and `filters`:

```go
var (
	matches []*Message
	lastID  string
	err     error
)

query := mojura.NewFilteringOpts(filters.Match("owners", "user_1"))
if matches, lastID, err = db.GetFiltered(query); err != nil {
	return err
}
```

`NewFilteringOpts` defaults to unlimited collection (`Limit: -1`). A zero-value
`FilteringOpts` sets `Limit` to zero and collects nothing. Multiple filters
intersect, with the first controlling traversal order. Comparisons use lexicographic
string ordering; entries can repeat when traversing multiple relationship
memberships. `Put` is an upsert; `Update` requires an existing entry. See
[the usage guide](docs/usage.md) for complete contracts.

## Development

Run the standard checks from the repository root (matching
[.github/workflows/ci.yml](.github/workflows/ci.yml)):

```sh
gofmt -l .
go vet ./...
go test -count=1 ./...
go test -count=1 -race ./...
```

Some legacy root tests share `./test_data`; do not store real data there or run
separate test processes concurrently in this checkout.

Pull requests use [.github/PULL_REQUEST_TEMPLATE.md](.github/PULL_REQUEST_TEMPLATE.md).
Mojura is distributed under the [MIT license](LICENCE).

## Contributors ✨

Thanks goes to these wonderful people ([emoji key](https://allcontributors.org/docs/en/emoji-key)):

<!-- ALL-CONTRIBUTORS-LIST:START - Do not remove or modify this section -->
<!-- prettier-ignore-start -->
<!-- markdownlint-disable -->
<table>
  <tr>
    <td align="center"><a href="http://itsmontoya.com"><img src="https://avatars2.githubusercontent.com/u/928954?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Josh</b></sub></a><br /><a href="https://github.com/mojura/mojura/commits?author=itsmontoya" title="Code">💻</a> <a href="https://github.com/mojura/mojura/commits?author=itsmontoya" title="Documentation">📖</a></td>
    <td align="center"><a href="https://github.com/dhalman"><img src="https://avatars3.githubusercontent.com/u/1349742?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Derek Halman</b></sub></a><br /><a href="https://github.com/mojura/mojura/commits?author=dhalman" title="Code">💻</a></td>
    <td align="center"><a href="https://github.com/russiansmack"><img src="https://avatars2.githubusercontent.com/u/5841757?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Sergey Anufrienko</b></sub></a><br /><a href="https://github.com/mojura/mojura/commits?author=russiansmack" title="Code">💻</a></td>
    <td align="center"><a href="http://mattstay.com"><img src="https://avatars0.githubusercontent.com/u/414740?v=4?s=100" width="100px;" alt=""/><br /><sub><b>Matt Stay</b></sub></a><br /><a href="#design-matthew-stay" title="Design">🎨</a></td>
    <td align="center"><a href="https://github.com/BrandenWilliams"><img src="https://avatars.githubusercontent.com/u/32830332?v=4?s=100" width="100px;" alt=""/><br /><sub><b>BrandenWilliams</b></sub></a><br /><a href="https://github.com/mojura/mojura/pulls?q=is%3Apr+reviewed-by%3ABrandenWilliams" title="Reviewed Pull Requests">👀</a></td>
  </tr>
</table>

<!-- markdownlint-restore -->
<!-- prettier-ignore-end -->

<!-- ALL-CONTRIBUTORS-LIST:END -->

This project follows the [all-contributors](https://github.com/all-contributors/all-contributors) specification. Contributions of any kind welcome!
