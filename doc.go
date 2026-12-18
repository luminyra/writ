// Package writ is a small toolkit for the application layer of a Go service
// in the DDD and CQRS style: use cases as typed command and query handlers,
// layers that wrap them, aggregates with a version and domain events, and
// the errors that use cases share.
//
// A use case is a [Handler]: a type with Handle(ctx, input) (result,
// error), or a [Func]. [NewCommand] and [NewQuery] name it, for traces,
// metrics and logs, and wrap it in layers from the outside in. A
// [Middleware] sees every call the same way, whatever the handler's types:
// [Validate], [Transaction], [Log], [Authenticate] and [Authorize] are
// middleware. A [Decorator] wraps one handler with typed code.
//
// An aggregate embeds a [Root], which holds its ID, the version it was
// loaded at and the [Event]s it recorded. A repository writes only where
// the stored version is still [Root.Version], returns [Conflict]
// otherwise, and calls [Track] after the write, which moves the aggregate
// to its next version and hands its events to the [Collector] of the
// command. The middleware Commit of github.com/luminyra/writ/writsql stages
// those events in a github.com/luminyra/dove/outbox table in the command's
// transaction, so they are published if and only if the command commits.
//
// The errors [ErrNotFound], [ErrConflict], [ErrUnauthenticated] and
// [ErrForbidden] carry an errs code and an HTTP status that
// github.com/luminyra/trans maps.
//
// writ depends on the standard library and github.com/luminyra/errs. Its
// companion modules add what needs more:
//
//   - github.com/luminyra/writ/writsql commits events to the outbox with the
//     command, and keeps projections that a query can wait for;
//   - github.com/luminyra/writ/otelwrit traces and measures calls;
//   - github.com/luminyra/writ/writpass finds the [Principal] in the
//     identity that a gateway signed;
//   - package github.com/luminyra/writ/writtest has an in-memory repository
//     and an event recorder for tests.
//
// writ is not a message bus and does not do event sourcing: handlers are
// called directly, and aggregates are stored as state.
package writ
