# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [otelwrit 0.3.1, writpass 0.1.2, writsql 0.7.1] - 2026-12-29

Released as `otelwrit/v0.3.1`, `writpass/v0.1.2`, `writsql/v0.7.1`.

### Dependencies

- [`otelwrit`](https://github.com/luminyra/writ/compare/otelwrit/v0.3.0...otelwrit/v0.3.1) updates its Go module dependencies, including `obs/telemetry v0.11.0`, `writ v0.5.0`.
- [`writpass`](https://github.com/luminyra/writ/compare/writpass/v0.1.1...writpass/v0.1.2) updates its Go module dependencies, including `seal v0.11.0`, `writ v0.5.0`.
- [`writsql`](https://github.com/luminyra/writ/compare/writsql/v0.7.0...writsql/v0.7.1) updates its Go module dependencies, including `cask v0.8.1`, `dove v0.6.0`, `dove/outbox v0.6.0`, `writ v0.5.0`.

## [writsql 0.7.0] - 2026-12-24

Released as `writsql/v0.7.0`.

### Added

- `writsql`: `ChangeLog` numbers what changed for whom in a read model, for clients that sync: `Record` and `RecordAll` number the changes in the projection's transaction, under a lock that makes them commit in the order of their numbers, `After` reads what changed for one principal since a number, removals included, and `Follow` gives every change to a function once across replicas, such as to tell connected devices. PostgreSQL and SQLite. The names of its tables can be set, for services that keep such a log already.

## [writsql 0.6.0] - 2026-12-23

Released as `writsql/v0.6.0`.

### Added

- `writsql`: `Projection.CreateTables` creates the tables and indexes that do not exist, in the transaction in its context if there is one, for programs that do not add `Schema` to their migrations.

### Changed

- `writsql` requires cask v0.8.0, for `cask.SplitName`.

## [writsql 0.5.0] - 2026-12-22

Released as `writsql/v0.5.0`.

### Added

- `writsql`: messages that `Outbox` and `Commit` stage carry the header `writ-pending` (`HeaderPending`) when more messages of the same aggregate version follow, naming their topics. `WithoutHeaders` leaves it out too.

### Fixed

- `writsql`: a `Projection` reaches a version with the last of its messages that its subscription receives, rather than the first, so `Wait` no longer returns while events of the version it waits for are still to be applied. Messages staged by an earlier version, without the new header, complete their version as before.

## [writsql 0.4.1, otelwrit 0.3.0] - 2026-12-20

Released as `writsql/v0.4.1` and `otelwrit/v0.3.0`.

### Changed

- `otelwrit`: a refused call, the caller's doing as `writ.Log` decides (a 4xx `HTTPStatus`, a validation error or a canceled call), keeps the span's status Unset and records no error event, so a span shows no error for a caller's mistake, nor a message that may carry their input. A failed call's status description is its `error.type` instead of the error's message; the error is still recorded as an event.

### Added

- `otelwrit`: `Middleware` takes options; `RefusedWhen` adds a classifier for an application's own refusals, as `writ.RefusedWhen` does for `Log`.

### Fixed

- `writsql`: a `Wait` that runs out of `MaxWait` no longer matches `context.DeadlineExceeded`, which, as documented, only an error of the caller's own context ending matches. Both still match `ErrBehind`.

## [0.5.0] - 2026-12-20

Released as `v0.5.0`.

### Added

- `ErrorValue`, a `Log` option that sets the value logged for a call's error, for example only its message instead of the attributes and stack trace an `errs` error carries.

## [0.4.0, writsql 0.4.0, otelwrit 0.2.0, writpass 0.1.1] - 2026-12-20

Released as `v0.4.0`, `writsql/v0.4.0`, `otelwrit/v0.2.0` and `writpass/v0.1.1`.

### Added

- `CommitTo` and `Sink` in the root module: a transaction of any `Transactor` whose sinks take the command's events in it, without the dove dependency of writsql.
- A middleware that passes on its handler's error, as is or wrapped, now returns the handler's result with it, so a handler that fails can return what it knows. A middleware's own error still returns the zero result.
- `Raise` sets the time of an `EventMeta` event that has none, as `Root.Record` does.
- `OnSuccess`, a typed decorator that calls a function with the input and result of each call that succeeds, for post-commit effects that need the result.

### Changed

- `writsql`: `Sink` is an alias of `writ.Sink`, and `CommitTo` calls `writ.CommitTo`.
- `otelwrit`: `Middleware(nil)` returns a nil middleware, which writ skips, instead of panicking. Requires writ v0.4.0.
- `writpass`: requires writ v0.4.0.

## [0.3.0, writsql 0.3.0] - 2026-12-20

Released as `v0.3.0` and `writsql/v0.3.0`.

### Changed

- **Breaking:** `Aggregate` no longer requires `ID() string` and `Version() int64`, only an embedded `Root`. An aggregate can declare an ID of its own, such as a `uuid.UUID` field or method. `IDOf` and `VersionOf` read the Root's ID and version whatever the aggregate declares; `writtest.Repo` uses them.
- **Breaking,** `writsql`: `Mapper` takes the command's context, which carries its transaction and trace: `func(ctx context.Context, e writ.Event) ([]dove.Message, error)`.
- `writsql`: `CommitTo` takes any `writ.Transactor` instead of only `*cask.DB`, so commands with sinks of their own run over fake stores in unit tests. `Outbox` and `Commit` still take a `*cask.DB`.

### Added

- `IDOf` and `VersionOf`.

## [0.2.0, writsql 0.2.0] - 2026-12-20

Released as `v0.2.0` and `writsql/v0.2.0`.

### Added

- `After` runs a function once the rest of the chain succeeded, for effects that must wait for the commit.
- `Log` takes options; `RefusedWhen` adds a classifier for an application's own refusals, logged at info level.
- `Collecting` reports whether a context collects events, since `Track` and `Raise` drop them without a collector.
- `writsql`: `CommitTo` runs a command in a transaction and hands its events to any number of `Sink`s in it. `Outbox` is the sink that `Commit` uses, so a command can stage in several outboxes, and an application can add its own sinks, such as an audit log.
- `writsql`: `WithoutHeaders` stops an outbox from adding the writ-* headers, for messages with a header contract of their own.

### Changed

- The doc comments of `Transaction` and `Collector` point at `writsql` instead of a nonexistent `durable` package.
- The `Root` doc says that an aggregate must not declare its own `ID` or `Version`, which would shadow Root's.

## [writsql 0.1.0, otelwrit 0.1.0, writpass 0.1.0] - 2026-12-18

Released as `writsql/v0.1.0`, `otelwrit/v0.1.0`, `writpass/v0.1.0`.

### Changed

- `writsql`, `otelwrit`, `writpass`: first releases, requiring writ v0.1.0 and the current Luminyra libraries instead of the repository's root module through a local replace.

## [0.1.0] - 2026-12-18

Released as `v0.1.0`.

### Added

- `Handler`, with the aliases `Command` and `Query`, and `Func`: use cases as typed handlers.
- `NewCommand` and `NewQuery` name a handler and wrap it in layers, outermost first: a `Middleware` sees every call as a `Call`, whatever the handler's types; a `Decorator` wraps one handler with typed code.
- Middleware: `Validate` (the `Validate() error` convention of veto), `Transaction` (any `Transactor`, such as `*cask.DB`), `Log`, `Authenticate` and `Authorize`.
- `Root`, `Aggregate`, `Event` and `EventMeta`: aggregates with an ID, a version for optimistic concurrency and recorded domain events. `Track` moves a saved aggregate to its next version and hands its events to the command's `Collector`; `Raise` adds events that no aggregate records.
- `Principal`, `WithPrincipal` and `PrincipalFrom`.
- `ErrNotFound`, `ErrConflict`, `ErrUnauthenticated` and `ErrForbidden`, with errs codes and HTTP statuses, and the constructors `NotFound` and `Conflict`.
- Package `writtest`: `Repo`, an in-memory repository with version checks; `Recorder`, which keeps the events of the commands that succeed; `Names`, `Find` and `AssertNames`.
- Module `writsql`: `Commit` stages the integration messages of a command's events in a dove/outbox table in the command's cask transaction. `Projection` applies them to a read model once, records the version each aggregate reached, and lets a query `Wait` for it.
- Module `otelwrit`: `Middleware` traces calls and records `writ.call.duration`.
- Module `writpass`: `Principal` reads the caller that seal/pass, a ward verifier or a seal verifier put in the context.
