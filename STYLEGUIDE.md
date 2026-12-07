# Go Style Guide

This document defines the coding standards for this repository.

The goal is clarity, consistency, and long-term maintainability.

We optimize for:

- Explicitness over cleverness.
- Small, focused functions.
- Predictable structure.
- Easy code review.

## Core Principles

- Write code that is obvious to the next engineer.
- Keep functions small and single-purpose.
- Prefer explicit declarations over inference.
- Avoid magic and hidden control flow.
- Reuse existing functionality rather than duplicating logic.
- Compose small functions into focused types, and focused types into small libraries.
- Structure the repository so it is easy to navigate.
- Let types and surrounding context convey meaning instead of repeating it in names.

Throughout this guide, **must**, **always**, and **never** indicate requirements. **Prefer** indicates the default approach, with exceptions when justified by clarity or correctness.

## Project Structure

### Package Organization

Organize repositories as a composition of small, purpose-built packages. Each package should behave like a small library with a clearly defined responsibility.

- Keep the root package focused on the primary public API and high-level orchestration.
- Extract distinct responsibilities into dedicated packages rather than continually expanding the root package.
- Design package boundaries proactively, not only when a package becomes excessively large.
- Keep package APIs small, intentional, and understandable in isolation.
- Minimize coupling and avoid circular dependencies.
- Encapsulate implementation details within the package responsible for them.
- Do not create a package for every type. Group types that share a cohesive responsibility.

Package boundaries should be driven by responsibility, not file count or lines of code. Do not place a type in the root package simply because the root package uses it.

**Preferred illustrative layout:**

```text
store/
    store.go
    transaction.go
    store_test.go
    disk/
        disk.go
        disk_test.go
        utils.go
    cache/
        cache.go
        cache_test.go
    tree/
        node.go
        cell.go
        node_test.go
        utils.go
```

The root package composes the smaller libraries. The smaller libraries should not depend on the root package.

#### Package Naming

- Use short, descriptive, lowercase names that communicate responsibility.
- Avoid stutter between package names and exported symbols: prefer `cache.Cache` over `cache.PageCache` when the package already conveys the relevant meaning.
- Avoid generic packages such as `common`, `shared`, `helpers`, or `utils` that collect unrelated functionality.
- Standalone helpers belong in the responsible package's `utils.go`, not a catch-all package.

#### Package Independence

- Design packages to operate and be tested independently whenever practical.
- Accept dependencies through constructors or narrowly scoped interfaces where appropriate.
- Avoid unnecessary knowledge of parent or sibling packages.
- Avoid global mutable state.
- Keep package-specific tests alongside their implementations.

Use `internal/` when a package is intentionally restricted to its permitted import tree. Use regular subpackages when independent consumption is intended. Separate packages do not require separate Go modules.

All file, constructor, method, utility, and test organization rules in this guide apply independently within each package.

### File Per Type

Each primary type must have its own file. All methods belonging to a type must live in the same file as its definition, including private helper methods.

Place constructors directly above the type definition and methods below it.

**Preferred:**

```text
client/
    client.go
    request.go
    response.go
    utils.go
    client_test.go
```

**Avoid:**

```text
client/
    client.go
    client_helpers.go
    client_methods.go
    request.go
    request_utils.go
    response.go
    helpers.go
```

If a type grows too large, consider extracting a new type rather than scattering its methods across multiple files.

This keeps related behavior together, makes navigation predictable, and makes refactoring safer.

### Utility Functions

Standalone helper functions must reside in `utils.go` within their respective package.

- Keep helper functions unexported unless they are intentionally part of the public API.
- Methods must remain in the same file as their type, even when they serve as helpers.
- Do not create alternate helper files such as `helpers.go`, `common.go`, or `<type>_utils.go`.
- Do not create a separate utility package solely to house helper functions.

**Preferred:**

```go
// utils.go

func normalizeKey(key string) (out string) {
    return strings.ToLower(strings.TrimSpace(key))
}
```

The distinction is simple: methods belong with their types; standalone helper functions belong in `utils.go`.

### Constructors

#### Naming

Constructor names must communicate whether they return a value or a pointer.

- `Make<Type>` constructs and returns a non-pointer value.
- `New<Type>` constructs and returns a pointer.
- Unexported constructors follow the same convention using `make<Type>` and `new<Type>`.
- Constructors must use named return values.
- Constructors must return their results explicitly.

#### Placement

Place constructors directly above the type they construct. When both constructors exist, place `New` before `Make`.

#### Initialization and Reuse

Prefer assigning fields directly on the named return variable when constructing a non-pointer value.

When both pointer and value constructors exist, the pointer constructor should delegate initialization to the value constructor. Do not duplicate initialization logic.

Only use this pattern when the initialized type is safe to copy. Types containing used mutexes, identity-sensitive state, or other non-copyable resources must be initialized in their final storage. Correctness takes precedence over constructor reuse.

Constructors should orchestrate construction, not implement every supporting operation inline. Extract distinct responsibilities such as choosing options, initialization, recovery, and cleanup into focused functions.

Use short, clear names for named return values and local variables when their types already convey their meaning.

**Preferred:**

```go
// NewFoo constructs a pointer to a Foo.
func NewFoo(bar, baz int) (out *Foo) {
    f := MakeFoo(bar, baz)
    return &f
}

// MakeFoo constructs a Foo.
func MakeFoo(bar, baz int) (f Foo) {
    f.Bar = bar
    f.Baz = baz
    return f
}

// Foo represents an example type.
type Foo struct {
    Bar int
    Baz int
}
```

**Avoid:**

```go
func NewFoo(bar, baz int) (out *Foo) {
    return &Foo{
        Bar: bar,
        Baz: baz,
    }
}

func MakeFoo(bar, baz int) (f Foo) {
    return Foo{
        Bar: bar,
        Baz: baz,
    }
}
```

The discouraged example duplicates initialization logic and repeats the type when a named return value is already available.

Do not use `New` for a value-returning constructor or `Make` for a pointer-returning constructor.

Do not introduce a second constructor solely to satisfy the naming convention; the convention describes how constructors should be named when needed.

## Formatting

- Always run `gofmt`.
- Follow standard Go formatting conventions.
- Keep vertical noise low.
- Use whitespace to separate logical units of work rather than individual statements.
- Avoid unnecessary blank lines.

### Blank Lines After Variable Blocks

Always include a blank line after a multiline `var` block when another statement follows it in the same scope.

**Preferred:**

```go
var (
    smallest int
    largest  int
)

smallest = in[0]
largest = in[0]
```

**Avoid:**

```go
var (
    smallest int
    largest  int
)
smallest = in[0]
largest = in[0]
```

### Blank Lines After Loops

Always include a blank line after a `for` loop when another statement follows it in the same scope. This applies to range loops, conditional loops, traditional `for` loops, and infinite loops.

**Preferred:**

```go
for _, v := range in {
    ttl += v
}

return ttl
```

**Avoid:**

```go
for _, v := range in {
    ttl += v
}
return ttl
```

## Naming

- Use descriptive, intention-revealing names.
- Avoid unnecessary abbreviations.
- Use verbs for functions and methods, such as `Build`, `Parse`, and `Fetch`.
- Use nouns for types, such as `Parser`, `Client`, and `Store`.
- Avoid stutter: prefer `client.Client` over `client.ClientClient`.

### Let Types Convey Meaning

Prefer short variable names when the type and surrounding context already convey their meaning. Avoid repeating information that is readily apparent from the type declaration.

**Preferred:**

```go
var (
    f   Foo
    c   Client
    s   Store
    err error
)
```

**Avoid:**

```go
var (
    fooValue       Foo
    clientInstance Client
    storeObject    Store
    operationError error
)
```

Use longer or more descriptive names when distinguishing multiple values of the same type or when a variable represents a specific responsibility.

```go
var (
    src Buffer
    dst Buffer
)
```

Prefer semantic clarity over either verbosity or brevity for its own sake. Apply this principle to local variables, receivers, and named return values.

## Variable Declarations

### Prefer `var` Over `:=`

Prefer explicit variable declarations. Use `var` by default, with narrow exceptions for simple local declarations.

Explicit declarations clarify scope and type, reduce accidental shadowing, and encourage intentional initialization.

**Preferred:**

```go
var (
    count int
    user  User
    ids   []string
    err   error
)
```

### Use `:=` for Simple Local Declarations

`:=` is acceptable when all of the following are true:

- The declaration is local and close to its first use.
- The right-hand side is short and obvious.
- The variable has no ambiguity in meaning or type.
- The statement does not risk shadowing an existing variable.

**Acceptable:**

```go
b := newMemory()
done := make(chan struct{}, 1)
timeout := 5 * time.Second
```

Short declarations are also appropriate in scoped control-flow constructs, such as map lookups and range loops:

```go
if v, ok := m[key]; ok {
    return v, nil
}
```

```go
for _, v := range in {
    ttl += v
}
```

### Use `var` for Shared, Reused, or Stateful Values

Use `var` when a variable is reused across branches, requires zero-value initialization, or benefits from explicit grouping.

**Preferred:**

```go
var (
    b   backend
    err error
)

if b, err = newFile(filepath); err != nil {
    return nil, err
}
```

### Combine Assignment and Error Checking

When assigning a result and an error to existing variables or fields, prefer assignment in the `if` initializer followed immediately by the error check. Declare any needed variables beforehand using `var`.

**Preferred:**

```go
var d disk
if d, err = makeDisk(path, create); err != nil {
    return nil, err
}

return &d, nil
```

Assign results directly to their intended destination when it is safe to do so. Avoid intermediate variables that exist only to transfer a result to another variable or field.

**Preferred:**

```go
if d.file, err = os.OpenFile(path, flags, 0o600); err != nil {
    return d, fmt.Errorf("open index %q: %w", path, err)
}
```

**Avoid:**

```go
f, err := os.OpenFile(path, flags, 0o600)
if err != nil {
    return d, fmt.Errorf("open index %q: %w", path, err)
}

d.file = f
```

Use a temporary value when an operation must succeed before an existing field or state can safely be replaced.

### Avoid Shadowing

Do not redeclare existing variables in nested scopes. Use assignment to an existing variable instead.

**Avoid:**

```go
var err error

if cond {
    err := doThing()
    if err != nil {
        return err
    }
}

return err
```

**Preferred:**

```go
var err error

if cond {
    if err = doThing(); err != nil {
        return err
    }
}

return err
```

## Named Returns

### Prefer Named Return Values

Named return values improve readability and self-documentation and provide an existing variable for constructing results.

Use them especially for:

- Constructors (required).
- Multiple return values.
- Public APIs.
- Non-obvious outputs.

**Preferred:**

```go
func Parse(input string) (out Result, err error) {
    // Parsing logic.
    return out, err
}
```

Prefer short return names when the type or function signature already conveys their meaning. Use descriptive names when they distinguish outputs or clarify semantics.

### No Naked Returns

Never use naked returns in functions with named return values. Always explicitly return the intended values, even when they have already been assigned.

Bare `return` is acceptable in functions that return no values, including test callbacks.

**Avoid:**

```go
func Parse(input string) (out Result, err error) {
    if input == "" {
        err = errors.New("empty")
        return
    }

    return
}
```

**Preferred:**

```go
func Parse(input string) (out Result, err error) {
    if input == "" {
        return out, errors.New("empty")
    }

    return out, err
}
```

Explicit returns make control flow easier to review and safer to refactor.

## Function Design

### Keep Functions Small

- Functions should fit comfortably on one screen as a guideline, not a rigid line limit.
- Each function should do one thing.
- If a function has multiple responsibilities, extract focused helpers.
- Decompose based on responsibility rather than line count. Even a short function may benefit from decomposition.
- Prefer composing clearly named operations over embedding detailed implementation logic in orchestration functions.

### Prefer Composition Over Large Methods

If a method grows too large, extract smaller private methods or extract a new type.

Do not split a type's methods across multiple files. Extract a new type when a separate responsibility warrants one.

Reuse existing functions instead of duplicating implementation logic. Extract shared logic when doing so improves clarity and maintainability.

### Prefer Direct Returns

When a function selects between complete, mutually exclusive results, return the selected value directly rather than initializing and conditionally mutating an intermediate variable.

**Preferred:**

```go
func getFlags(create bool) (flags int) {
    switch create {
    case true:
        return os.O_RDWR | os.O_CREATE | os.O_EXCL

    default:
        return os.O_RDWR
    }
}
```

**Avoid:**

```go
func getFlags(create bool) (flags int) {
    flags = os.O_RDWR
    if create {
        flags |= os.O_CREATE | os.O_EXCL
    }

    return flags
}
```

Incremental mutation remains appropriate when a value genuinely needs to be accumulated or composed from independent conditions.

## Control Flow

### Use Early Returns

Reduce nesting and keep control flow flat. Handle guard conditions before the primary logic.

```go
if err != nil {
    return out, err
}
```

### Prefer Switch Statements for Mutually Exclusive Branches

Prefer `switch` statements over `if`/`else` and `if`/`else if`/`else` chains when selecting mutually exclusive alternatives or when only the first matching condition should execute. This includes simple boolean branching.

Use an expression switch when branching on one value and an expressionless switch when evaluating different conditions.

**Preferred — boolean branching:**

```go
func construct(d *disk, create bool) (err error) {
    switch create {
    case true:
        return d.initialize()
    default:
        return d.recover()
    }
}
```

**Avoid:**

```go
if create {
    return d.initialize()
} else {
    return d.recover()
}
```

**Expressionless switch:**

**Preferred:**

```go
switch {
case v < 0:
    return ErrNegative
case v == 0:
    return ErrZero
default:
    return nil
}
```

**Avoid:**

```go
if v < 0 {
    return ErrNegative
} else if v == 0 {
    return ErrZero
} else {
    return nil
}
```

Single-condition guards, early returns, error checks, and conditional operations without an alternative branch should remain `if` statements.

### Use Independent If Statements for Independent Conditions

Use separate `if` statements when multiple conditions may be true and every matching condition must execute.

Do not combine independent conditions into a `switch` merely to satisfy the switch preference. Correctness takes precedence over stylistic preferences.

**Preferred:**

```go
func addAllWithRange(in []int) (ttl, delta int) {
    var (
        smallest int
        largest  int
    )

    if len(in) == 0 {
        return ttl, delta
    }

    smallest = in[0]
    largest = in[0]

    for _, v := range in {
        if v < smallest {
            smallest = v
        }

        if v > largest {
            largest = v
        }

        ttl += v
    }

    delta = largest - smallest
    return ttl, delta
}
```

This example illustrates grouped variable declarations, blank lines after declaration blocks and loops, short variable names, named returns, independent conditions, and explicit returns.

## Error Handling

- Handle errors immediately.
- Do not silently discard errors.
- External or operational errors must include meaningful context when returned.
- Wrap errors from filesystem, network, I/O, and system operations using `fmt.Errorf` with `%w` to preserve the underlying error.
- Errors from operations such as `os.Open`, `os.OpenFile`, `Read`, `Write`, and `Close` must be wrapped with context when returned.
- Return descriptive sentinel contract or state errors directly.

### Operational Errors

**Preferred:**

```go
if err != nil {
    return out, fmt.Errorf("load user %q: %w", id, err)
}
```

Include the failed operation and relevant identifiers when useful. Avoid context that merely repeats the underlying error.

**Avoid:**

```go
if err != nil {
    return out, err
}
```

The discouraged example applies to external or operational errors that lack the required context, not to all error returns.

### Sentinel and State Errors

Return descriptive sentinel errors directly when they represent an established contract or state condition.

```go
if closed {
    return ErrIsClosed
}
```

### Cleanup and Recovery

Keep error handling straightforward at the point of failure. Extract multi-step cleanup or recovery into a dedicated helper instead of embedding nested cleanup logic in constructors or other orchestration functions.

- Preserve the original failure as well as any additional cleanup errors.
- Use `errors.Join` when multiple errors must be returned together; nil errors do not need to be filtered manually.
- Provide operation context for cleanup errors, just as for other operational errors.
- Do not discard the primary error by overwriting it with a cleanup result.
- Preserve resource ownership and the existing cleanup contract, including which files or resources may be removed.

### Complete Constructor Composition Example

The following example illustrates constructor delegation, direct assignment, immediate error handling, boolean switches, and focused standalone helpers. It assumes `disk` is safe to copy after initialization and that its existing `initialize`, `recover`, and `close` methods remain in `disk.go`. The `close` method is assumed to provide context for any underlying I/O errors.

**disk.go** (constructor and type excerpt):

```go
func newDisk(path string, create bool) (out *disk, err error) {
    var d disk
    if d, err = makeDisk(path, create); err != nil {
        return nil, err
    }

    return &d, nil
}

func makeDisk(path string, create bool) (d disk, err error) {
    flags := getFlags(create)
    if d.file, err = os.OpenFile(path, flags, 0o600); err != nil {
        return d, fmt.Errorf("open index %q: %w", path, err)
    }

    if err = construct(&d, create); err != nil {
        return d, errors.Join(err, teardown(&d, path, create))
    }

    return d, nil
}

type disk struct {
    file *os.File
}
```

**utils.go:**

```go
func construct(d *disk, create bool) (err error) {
    switch create {
    case true:
        return d.initialize()
    default:
        return d.recover()
    }
}

func teardown(d *disk, path string, create bool) (err error) {
    if err = d.close(); !create {
        return err
    }

    if removeErr := os.Remove(path); removeErr != nil {
        return errors.Join(err, fmt.Errorf("remove uninitialized index %q: %w", path, removeErr))
    }

    return err
}

func getFlags(create bool) (flags int) {
    switch create {
    case true:
        return os.O_RDWR | os.O_CREATE | os.O_EXCL

    default:
        return os.O_RDWR
    }
}
```

The creation error is retained by the caller, while `teardown` returns any cleanup errors. The removal path is reached only for a newly created file after successful exclusive open. These are illustrative excerpts, not a complete storage implementation.

## Interfaces

- Accept interfaces where an abstraction is appropriate.
- Return concrete types by default.
- Keep interfaces small and behavior-focused.
- Define interfaces near where they are used.

## Receivers

- Use pointer receivers for large structs or when mutating state.
- Keep receiver names short, such as `s`, `c`, or `p`.
- Use consistent receiver names across methods of the same type.
- Never use `this` as a receiver name.

## Comments

- All exported types, functions, methods, and interfaces must have GoDoc comments.
- GoDoc comments must begin with the name of the exported symbol.
- Explain why rather than restating what the code does. For public APIs, describe their purpose and relevant behavior.
- Keep comments concise. Err on the side of brevity.
- Avoid restating obvious code.
- Private functions may be commented consistently for navigation and readability.
- Private-function comments must remain concise and non-redundant.
- Comments should rarely exceed a few short lines unless documenting complex behavior.

**Preferred:**

```go
// MakeService constructs a Service with the provided Store.
func MakeService(store Store) (s Service) {
    s.store = store
    return s
}

// Service coordinates request handling and persistence.
type Service struct {
    store Store
}

// Handle processes the incoming request and persists its result.
func (s *Service) Handle(req Request) (err error) {
    return s.store.Save(req)
}
```

**Avoid:**

```go
// Handle handles the request.
```

```go
// i increments by 1.
i++
```

## Tests

- Prefer table-driven tests.
- Keep setup explicit.
- Avoid clever test abstractions.
- Cover behavior, including relevant edge cases.
- Apply the same naming, formatting, variable declaration, and control-flow conventions to test code.

**Preferred:**

```go
func Test_addAllWithRange(t *testing.T) {
    type testcase struct {
        name  string
        in    []int
        ttl   int
        delta int
    }

    var tests = []testcase{
        {
            name:  "empty",
            in:    nil,
            ttl:   0,
            delta: 0,
        },
        {
            name:  "positive values",
            in:    []int{2, 4, 6},
            ttl:   12,
            delta: 4,
        },
        {
            name:  "negative values",
            in:    []int{-6, -4, -2},
            ttl:   -12,
            delta: 4,
        },
        {
            name:  "mixed values",
            in:    []int{-2, 0, 3},
            ttl:   1,
            delta: 5,
        },
    }

    for _, tt := range tests {
        t.Run(tt.name, func(t *testing.T) {
            ttl, delta := addAllWithRange(tt.in)
            if ttl != tt.ttl || delta != tt.delta {
                t.Errorf("got (%d, %d), want (%d, %d)", ttl, delta, tt.ttl, tt.delta)
            }
        })
    }
}
```

For methods, follow the existing test naming pattern `Test_<Type>_<Method>`, such as `Test_Buffer_Write`.

## PR Checklist

Before opening a PR:

- [ ] `gofmt` applied.
- [ ] Root package is focused on the public API and orchestration.
- [ ] Distinct responsibilities are organized into small, cohesive packages without unnecessary coupling or fragmentation.
- [ ] One file per primary type.
- [ ] All methods for a type live in the same file as the type definition.
- [ ] Standalone helper functions reside in `utils.go`.
- [ ] Constructors follow the `New`/`Make` naming convention.
- [ ] Constructors appear directly above their type, with `New` before `Make` when both exist.
- [ ] Constructor initialization logic is reused when safe, rather than duplicated.
- [ ] Constructors orchestrate focused operations and do not copy non-copyable state.
- [ ] Blank lines follow multiline `var` blocks and loops when applicable.
- [ ] Names are concise and intention-revealing.
- [ ] Functions are small and focused, with decomposition driven by responsibility.
- [ ] Direct returns are preferred over unnecessary intermediate state.
- [ ] Named returns are used appropriately.
- [ ] No naked returns in value-returning functions.
- [ ] `var` is preferred over `:=`, except for appropriate local declarations.
- [ ] No variable shadowing.
- [ ] Assignment and error checks are combined where appropriate, with direct assignment to destination fields when safe.
- [ ] Control flow is flat and uses early returns where appropriate.
- [ ] Switch statements are preferred for mutually exclusive branches, including boolean alternatives.
- [ ] Independent conditions remain independent `if` statements.
- [ ] External and operational errors include context and preserve underlying errors.
- [ ] Sentinel and state errors remain direct when appropriate.
- [ ] Multi-step cleanup is extracted and both primary and cleanup errors are preserved.
- [ ] Exported symbols have GoDoc comments.
- [ ] Tests cover behavior and relevant edge cases.
