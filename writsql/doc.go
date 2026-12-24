// Package writsql makes the domain events of writ commands durable and
// keeps read models up to date from them, on PostgreSQL or SQLite through
// github.com/luminyra/cask and github.com/luminyra/dove/outbox.
//
// [Commit] runs a command in a cask transaction and, before it commits,
// stages the integration messages of the events its aggregates recorded in
// the outbox table, through Outbox.TxPublisher and cask's TxOf. The outbox
// relay publishes them once the transaction has committed, so an event is
// never lost to a crash between the commit and the publication, and never
// published for a command that rolled back. [CommitTo] runs any number of
// [Sink]s in the transaction instead: several [Outbox] sinks, or an
// application's own, such as an audit log.
//
// A [Projection] applies those messages to a read model in a transaction
// that also records the message as handled, through dove.Dedup and
// outbox.CompleteTx, and the version of the aggregate it reached. A query
// calls [Projection.Wait] with the version a command returned to read its
// own write.
//
// A [ChangeLog] numbers what a projection changed for whom, so that a client
// can ask for everything after the last change it has seen.
package writsql
