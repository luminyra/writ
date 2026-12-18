# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
