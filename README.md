<img align="right" src="https://images.luminyra.dev/luminyra/github/writ/logo-v5.webp" alt="A brown quill and a scroll with a coral wax seal." width="96" height="96">

# writ

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/writ.svg)](https://pkg.go.dev/github.com/luminyra/writ)
[![CI](https://github.com/luminyra/writ/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/writ/actions/workflows/ci.yml)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

writ is the application layer of a Go service, kept small. Each use case
is a typed command or query handler, in a file of its own. Layers wrap it:
validation, a transaction, a trace, a log line and a permission check. Its
aggregates carry a version and record domain events. When a command
commits, those events are already in your outbox table, in the same
transaction. Read models follow them, and a query can wait until they
include the caller's own write.

- **Typed handlers, no bus.** A use case is a `Handler[In, Out]`, called
  directly. There is no reflection, no registry and no `any` in your code.
- **One chain, two kinds of layer.** A `Middleware` works for every
  handler: tracing, logging, validation, transactions. A `Decorator` wraps
  one handler with typed code. Both go in one list, outermost first.
- **Aggregates with a version.** Embed `writ.Root`. A repository writes
  only where the row still has the version it loaded, and a lost race is
  `ErrConflict`.
- **Events that cannot get lost.** `writsql.Commit` stages the integration
  messages of the command's events in a dove/outbox table, in the
  command's cask transaction. A crash after the commit cannot lose them,
  and a rollback discards them.
- **Projections you can wait for.** A `writsql.Projection` applies each
  message once and records the version each aggregate reached. `Wait`
  lets a query read its own write. A `writsql.ChangeLog` tells clients what
  changed since they last asked.
- **Small dependencies.** The root module needs the standard library and
  errs. SQL, OpenTelemetry and identity live in their own modules.

<p align="center"><img src="https://images.luminyra.dev/luminyra/github/writ/cover.webp" alt="A blue quill signs a scroll with a red wax seal." width="640"></p>

## Contents

- [When to use it](#when-to-use-it) · [What it is not](#what-it-is-not) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [Guarantees and limits](#guarantees-and-limits)
- [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use writ in a service whose writes follow business rules and whose other
services, or screens, react to them:

- An order is placed, paid and shipped. Each step checks the state it
  starts from, and billing and email must hear of each one exactly when it
  happened.
- A screen lists what a command just changed, from a read model that a
  consumer builds, and must not show the list from before the change.
- Several services share how use cases are named, traced, validated,
  authorized and logged, and you want that written once.

## What it is not

writ is not a framework and not a message bus. It does not discover
handlers, route commands by type, or generate code. It does not do event
sourcing either: aggregates are stored as state, and events are what the
state change tells others. Sagas and long waits belong in
[tide](https://github.com/luminyra/tide), and messaging in
[dove](https://github.com/luminyra/dove).

## Install

```sh
go get github.com/luminyra/writ
go get github.com/luminyra/writ/writsql   # outbox and projections, on cask and dove
go get github.com/luminyra/writ/otelwrit  # OpenTelemetry
go get github.com/luminyra/writ/writpass  # the principal from gateway headers
```

writ requires Go 1.27 or later. The root module imports the standard
library and `github.com/luminyra/errs`. `writsql` adds cask, dove and
dove/outbox, `otelwrit` adds obs/telemetry and OpenTelemetry, and
`writpass` adds seal.

## Getting started

Keep one use case per file: the input, its validation, the handler and its
constructor.

```go
// application/command/place_order.go
package command

type PlaceOrder struct {
	ID       string
	Customer string
	Total    int64
}

func (c PlaceOrder) Validate() error {
	return veto.All(
		veto.Field("id", c.ID, veto.Required),
		veto.Field("total", c.Total, veto.Between[int64](1, 1_000_000)),
	)
}

type PlaceOrderHandler struct{ orders domain.Orders }

func NewPlaceOrder(orders domain.Orders) PlaceOrderHandler { return PlaceOrderHandler{orders} }

// Handle returns the order's version, for a query that must see the write.
func (h PlaceOrderHandler) Handle(ctx context.Context, c PlaceOrder) (int64, error) {
	o := domain.PlaceOrder(c.ID, c.Customer, c.Total)
	if err := h.orders.Save(ctx, o); err != nil {
		return 0, err
	}
	return o.Version(), nil
}
```

The aggregate embeds `writ.Root` and records what happened:

```go
// domain/order.go
type Order struct {
	writ.Root
	Customer string
	Total    int64
	Status   string
}

type OrderPlaced struct {
	writ.EventMeta
	Customer string `json:"customer"`
	Total    int64  `json:"total"`
}

func PlaceOrder(id, customer string, total int64) *Order {
	o := &Order{Root: writ.NewRoot(id), Customer: customer, Total: total, Status: "placed"}
	o.Record(&OrderPlaced{Name: "order.placed", Customer: customer, Total: total})
	return o
}
```

The repository writes in the transaction of the context, guards updates
with the version, and calls `writ.Track` after each write:

```go
func (r Orders) Save(ctx context.Context, o *domain.Order) error {
	conn := r.db.Conn(ctx)
	if o.Version() == 0 {
		_, err := conn.ExecContext(ctx, `INSERT INTO orders (id, customer, total, status, version) VALUES ($1, $2, $3, $4, 1)`,
			o.ID(), o.Customer, o.Total, o.Status)
		if err != nil {
			return err
		}
	} else {
		res, err := conn.ExecContext(ctx, `UPDATE orders SET status = $2, version = $3 WHERE id = $1 AND version = $4`,
			o.ID(), o.Status, o.Next(), o.Version())
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return writ.Conflict("order", o.ID(), o.Version())
		}
	}
	writ.Track(ctx, o)
	return nil
}
```

Wire the use case once, at startup:

```go
db, err := cask.Open("pgx", cfg.Database, cask.Config{Dialect: cask.Postgres})
box, err := outbox.New(db.Pool(), outbox.Config{Dialect: outbox.Postgres})

commit := writsql.Commit(db, box, func(ctx context.Context, e writ.Event) ([]dove.Message, error) {
	switch e := e.(type) {
	case *domain.OrderPlaced:
		body, err := json.Marshal(e)
		return []dove.Message{{Topic: "shop.orders.placed", Payload: body}}, err
	}
	return nil, nil // the other events stay internal
})

placeOrder := writ.NewCommand("orders.PlaceOrder", command.NewPlaceOrder(orders),
	otelwrit.Middleware(ins),
	writ.Log(logger),
	writ.Authenticate(writpass.Principal, true),
	writ.Validate(),
	commit,
)

app.Add(srv.Serve("outbox", box.Relay(broker, outbox.RelayConfig{})))
```

A transport calls `placeOrder.Handle(ctx, cmd)`. The [runnable
examples](example_test.go) use the in-memory repository of `writtest`, and
the [writsql example](writsql/example_test.go) runs on SQLite.

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/writ/demo.webp"><img src="https://images.luminyra.dev/luminyra/github/writ/demo.webp" alt="PlaceOrder saves the order and its outbox message in one transaction. The relay delivers the event to a projection that updates the read model." width="960"></a></p>

## Common tasks

### Order the layers

Layers run from the outside in: the first sees the call first and the
result last. A sensible order is: trace, log, authenticate, authorize,
validate, then the transaction or `writsql.Commit`. Invalid or forbidden
calls then open no transaction, and the trace covers everything. Nil
layers are skipped, so a layer can be optional.

### Write a middleware

A `Middleware` gets the context, the `Call` (operation, kind and input)
and `next`:

```go
func Timeout(d time.Duration) writ.Middleware {
	return func(ctx context.Context, call writ.Call, next func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, d)
		defer cancel()
		return next(ctx)
	}
}
```

When it returns an error of its own, the handler returns its zero result
and that error. When it passes on the handler's error, as is or wrapped,
the handler's result comes with it, so a handler that fails can return
what it knows, such as the record it refused to change. Don't read such a
result as committed: the transaction rolled back. Use a `Decorator[In, Out]` when you need the typed input or
result, such as to replay the stored result of an idempotent request.
`NewCommand` panics if a decorator's types differ from the handler's.

### Run something after the commit, or log your own refusals

`writ.After(fn)` runs `fn` once the rest of the chain succeeded. Put it
outside the transaction layer for an effect that must not happen when the
command fails, such as an alert or a cache eviction. When the effect needs
the result, such as the revision a command published, use the typed
decorator `writ.OnSuccess(func(ctx, in, out))` in the same place.
`writ.Log` logs 4xx,
validation and canceled errors at info level; pass
`writ.RefusedWhen(fn)` for your own error types that carry no HTTP status.
The error is logged as is, so an error from `errs` writes its stack trace;
pass `writ.ErrorValue(fn)` to log another value instead, such as only the
message.

### Load, change, save

A command loads the aggregate, calls a domain method that checks the rules
and records an event, and saves it. When two commands race, the second
`Save` matches no row and returns `writ.Conflict`. The error matches
`writ.ErrConflict` and maps to HTTP 409 or gRPC `ABORTED`. Let the client
retry, or load and apply again. `writ.NotFound(kind, id)` matches
`writ.ErrNotFound`, which maps to 404.

### Map domain events to integration events

The mapper passed to `writsql.Commit` decides what leaves the service.
Return no message for an event that stays internal, and several for an
event that several topics carry. Commit fills in what a message leaves
empty. The key is the aggregate ID, which keeps one aggregate's messages
in order. The time is the event's. The headers `writ-event`,
`writ-aggregate` and `writ-version` name the event, the aggregate and its
version. When one change stages several messages of a version, all but the
last also carry `writ-pending`, the topics of those that follow. Keep the
payload a contract of its own, not your domain struct,
once other teams consume it. When the messages leave the service with a
header contract of their own, pass `writsql.WithoutHeaders()`; projections
need the headers, so keep them on an outbox that projections read.

The mapper gets the command's context. It runs in the transaction, so it
can read there through `db.Conn(ctx)`, and the context carries the trace,
for a mapper that injects it into the headers. It runs again when the
transaction is retried, so it must not write.

### Write events to more than one place

`writ.CommitTo(tx, sinks...)` runs the command in a transaction of any
`writ.Transactor` and, once the handler succeeded, hands the collected
events to each sink in turn, in that transaction. A sink is a
`func(ctx, []writ.Event) error`; its error rolls back the command. It lives
in the root module, so a service whose events stay in its own tables, such
as an audit log, needs no messaging dependency:

```go
commit := writ.CommitTo(db, audit.Sink)
```

`writsql.Commit(db, box, m)` is `writ.CommitTo(db, writsql.Outbox(db, box,
m))`, and `writsql.CommitTo` and `writsql.Sink` are the same as writ's.

```go
commit := writ.CommitTo(db,
	writsql.Outbox(db, work, workMessages),                            // jobs for this service
	writsql.Outbox(db, events, eventMessages, writsql.WithoutHeaders()), // public events
	audit.Sink,                                                         // an audit row per event
)
```

Unit tests can run commands with their own sinks over a fake store's
transactor. `writsql.Outbox` needs the `*cask.DB`.

`writ.Collecting(ctx)` reports whether a context collects events, for a
repository or a test that wants to catch a save outside such a layer,
where `Track` and `Raise` drop them.

### Build a read model and read your own write

```go
summary, err := writsql.NewProjection(db, box, writsql.ProjectionConfig{Name: "orders.summary"},
	func(ctx context.Context, msg dove.Message) error {
		var e OrderPlaced
		if err := json.Unmarshal(msg.Payload, &e); err != nil {
			return dove.Permanent(err)
		}
		_, err := db.Conn(ctx).ExecContext(ctx, `INSERT INTO order_summary ... ON CONFLICT ...`, ...)
		return err
	})

src, err := broker.Subscribe("shop.orders.placed", summary.Name())
app.Add(srv.Serve("orders.summary", dove.NewConsumer(src, summary.Handler(),
	dove.ConsumerConfig{Ordering: dove.OrderByKey})))
```

The command returns the version its aggregate reached. The client sends
it with the query that follows, and the query waits for it before
reading:

```go
if err := summary.Wait(ctx, orderID, q.MinVersion); errors.Is(err, writsql.ErrBehind) {
	// Still behind after MaxWait (5s by default): answer from the read
	// model anyway and say it may be stale, or ask the client to retry.
}
```

The position reaches a version once the last of its messages that the
projection's subscription receives is applied, so `Wait` also holds when one
command records several events. Give a projection one subscription, with a
pattern such as `shop.orders.*` if it needs several topics, and `OrderByKey`:
nothing orders the messages of separate subscriptions.

Add `summary.Schema()` and `box.Schema()` to your migrations. Where there are
none, `summary.CreateTables(ctx)` creates the projection's table. Every
projection in a database shares the position table, `writ_projection`.

### Let clients sync what changed

A client that keeps a copy of what its user sees asks for the changes since
its last call. `writsql.ChangeLog` is the log behind such a call: one row for
each person and thing, with the number of its latest change. The projection
records who saw the thing before and who sees it now, in the transaction that
updates the read model:

```go
log, err := writsql.NewChangeLog(db, writsql.ChangeLogConfig{Name: "shop.changes"})

// in the projection's apply function
err := log.Record(ctx, "order", orderID, before, after) // removed for those only in before

// in the Sync query: read each thing as it is now, or tell that it is removed
changes, err := log.After(ctx, userID, cursor, 200) // the next cursor is the last Seq
```

A lock makes the changes commit in the order of their numbers, so a cursor
never skips one. Without it, a transaction that took number 7 could commit
after a client has read number 8. The projections that share a log therefore
write one after the other. A projection that reads who sees a thing before and
after its update calls `log.Lock(ctx)` first.

`log.Follow` gives the changes for everybody to a function once, whatever the
number of replicas, such as to push "sync now" to the connected devices. Call
it from a tick job:

```go
tick.Job{Name: "push", Schedule: tick.Every(time.Second), Overlap: tick.Skip, Timeout: 30 * time.Second,
	Run: func(ctx context.Context) error {
		_, err := log.Follow(ctx, "devices", 500, pushToDevices)
		return err
	}}
```

Add `log.Schema()` to your migrations. The names of the tables and the
sequence can be set, for a service that has such tables already.

### Find the caller

`writ.Authenticate(find, required)` puts a `writ.Principal` in the
context, which handlers read with `writ.PrincipalFrom`. `writpass.Principal`
finds it in what seal verified: the `Identity-*` headers that quay or pier
signed, read by `pass.Verifier` or a ward `Verifier`, or a verified
token's claims. Any other source works through a function of your own.
`writ.Authorize` checks a policy:

```go
writ.Authorize(func(p writ.Principal) error {
	if !p.HasOrgRole("owner", "admin") {
		return writ.ErrForbidden
	}
	return nil
})
```

A message consumer acting for a user calls `writ.WithPrincipal` before
calling the use case.

### Test a use case

```go
orders := writtest.NewRepo[domain.Order]("order")
var events writtest.Recorder
place := writ.NewCommand("orders.PlaceOrder", command.NewPlaceOrder(orders), writ.Validate(), events.Middleware())

_, err := place.Handle(ctx, command.PlaceOrder{ID: "o-1", Customer: "c-1", Total: 100})
writtest.AssertNames(t, events.Take(), "order.placed")
placed, _ := writtest.Find[*domain.OrderPlaced](events.Events())
```

`Repo` copies aggregates in and out and checks versions like a SQL
repository. `Recorder` keeps the events of the commands that succeed, as
the outbox would. To fix the time that `Record` stamps, run the test in a
`testing/synctest` bubble, or set `At` in the domain method.

## How it works

`NewCommand` builds the chain once. A `Middleware` becomes a small
generic wrapper that turns the call into a `Call` and the rest of the
chain into `next`. A `Decorator` is called with the handler's `Info`. A
call costs one closure per middleware, and no reflection.

`Root.Record` appends the event and fills in its `EventMeta`: the
aggregate ID, the version the aggregate reaches when saved
(`Version()+1`), and the time. `writ.Track` moves the aggregate to that
version and hands its events to the `Collector` in the context.
`writsql.Commit` puts a fresh collector in the context of each call,
inside a cask transaction. When the handler returns nil, Commit maps the
collected events and stages the messages through
`Outbox.TxPublisher(db.TxOf)`, on the same `*sql.Tx` as your writes. It
wakes the relay after the commit.

A `Projection`'s handler is `dove.Dedup` with the outbox's SQL dedup
store and the projection's name as the group. In one cask transaction, it
locks the aggregate's row in the position table, inserting it first if
need be. A message older than the position is skipped. Otherwise the
handler moves the position up, runs your `Apply`, and marks the message
as handled with `outbox.CompleteTx`. `Wait` reads the position every
`Poll` (50ms), and right away when this process applies a message.

## Guarantees and limits

1. **Events commit with the change.** Messages are staged in the
   command's transaction. They are relayed if and only if it commits,
   including when it joins an outer cask transaction. Delivery after that
   is at least once, with stable message IDs.
2. **Read models apply each message once.** The read model update, the
   dedup record and the position commit together. A redelivery, or a
   message older than the position, changes nothing.
3. **Optimistic concurrency is yours to enforce.** writ gives the version
   (`Version`, `Next`), the error (`Conflict`) and the event version. The
   `WHERE version = ?` is in your repository, where the SQL is.
4. **Order needs ordered consumption.** Commit keys messages by aggregate
   ID. Consume projections with `dove.OrderByKey`, or a message that
   arrives after a newer one of its aggregate is skipped as old.
5. **Retries run the command again.** cask retries a transaction that
   failed to serialize, which calls your handler and mapper again. Load
   inside the handler, and keep the mapper free of side effects.
6. **Events need a saved aggregate.** Events of an aggregate that no
   repository tracks are never published. Use `writ.Raise` for events
   that no aggregate records.

Projections and change logs support PostgreSQL and SQLite, like tide.
`Commit` works on every engine that cask and dove/outbox support. `Wait` polls the
database, so keep `MaxWait` short. It is meant to cover the relay and
consumer lag of a healthy system, not an outage.

## API at a glance

| Task | API |
| --- | --- |
| Use cases | `Handler`, `Command`, `Query`, `Func`, `NewCommand`, `NewQuery`, `Info`, `Kind` |
| Layers | `Layer`, `Middleware`, `Call`, `Decorator` |
| Built-in middleware | `Validate`, `Transaction`, `Transactor`, `CommitTo`, `Sink`, `Log`, `LogOption`, `RefusedWhen`, `ErrorValue`, `After`, `OnSuccess`, `Authenticate`, `Authorize` |
| Aggregates and events | `Root`, `NewRoot`, `LoadRoot`, `Aggregate`, `Event`, `EventMeta`, `Track`, `Raise`, `Collector`, `Collect`, `Collecting`, `IDOf`, `VersionOf` |
| Caller | `Principal`, `WithPrincipal`, `PrincipalFrom`, `writpass.Principal`, `writpass.FromIdentity` |
| Errors | `ErrNotFound`, `ErrConflict`, `ErrUnauthenticated`, `ErrForbidden`, `NotFound`, `Conflict`, `KindKey`, `IDKey`, `VersionKey` |
| Outbox | `writsql.Commit`, `writsql.CommitTo`, `writsql.Sink`, `writsql.Outbox`, `writsql.Option`, `writsql.WithoutHeaders`, `writsql.Mapper`, `HeaderEvent`, `HeaderAggregate`, `HeaderVersion` |
| Projections | `writsql.NewProjection`, `ProjectionConfig`, `Apply`, `Projection.Handler`, `Projection.Wait`, `Projection.Version`, `Projection.Schema`, `Projection.CreateTables`, `ErrBehind` |
| Sync | `writsql.NewChangeLog`, `ChangeLogConfig`, `Change`, `ChangeLog.Record`, `ChangeLog.RecordAll`, `ChangeLog.Lock`, `ChangeLog.After`, `ChangeLog.Follow`, `ChangeLog.Schema`, `ChangeLog.CreateTables` |
| Telemetry | `otelwrit.Middleware` |
| Tests | `writtest.Repo`, `writtest.Recorder`, `Names`, `Find`, `AssertNames` |

## Development

`make check` checks formatting and module metadata. It vets all four
modules and checks `go fix`. It runs shuffled race tests and enforces 95%
statement coverage in each module. The writsql suite runs on SQLite there.

`make integration` starts a disposable PostgreSQL 18.7 container and runs
the same suite there. It covers concurrent deliveries to a projection and
a relay that starts only after the commit.

## Versioning

writ follows [semantic versioning](https://semver.org/). Minor releases
before v1.0 may change the API. Changes are listed in the
[changelog](CHANGELOG.md).

writ is released under the [MIT License](LICENSE).
