package writ

import (
	"context"
	"sync"
	"time"
)

// Event is a domain event: something that happened to an aggregate, named
// in the past tense, such as "order.placed". Define one struct per event,
// embed [EventMeta] in it for the name, the aggregate, the version and the
// time, and record it with [Root.Record].
type Event interface {
	// EventName is the stable name of the event, such as "order.placed".
	EventName() string
	// AggregateID is the ID of the aggregate the event happened to.
	AggregateID() string
	// AggregateVersion is the version the aggregate reaches when the
	// command that recorded the event commits, or zero when unknown.
	AggregateVersion() int64
	// OccurredAt is when the event happened.
	OccurredAt() time.Time
}

// EventMeta implements [Event] for a struct that embeds it. [Root.Record]
// fills in what an EventMeta leaves empty, so an aggregate only names the
// event:
//
//	type OrderPlaced struct {
//		writ.EventMeta
//		Total int64 `json:"total"`
//	}
//
//	o.Record(&OrderPlaced{Name: "order.placed", Total: total})
//
// Record events by pointer, so that Record can fill them in.
type EventMeta struct {
	// Name is the event's name.
	Name string `json:"name"`
	// Aggregate is the ID of the aggregate.
	Aggregate string `json:"aggregate"`
	// Version is the aggregate's version once the command that recorded
	// the event commits.
	Version int64 `json:"version"`
	// At is when the event happened.
	At time.Time `json:"at"`
}

// EventName returns m.Name.
func (m EventMeta) EventName() string { return m.Name }

// AggregateID returns m.Aggregate.
func (m EventMeta) AggregateID() string { return m.Aggregate }

// AggregateVersion returns m.Version.
func (m EventMeta) AggregateVersion() int64 { return m.Version }

// OccurredAt returns m.At.
func (m EventMeta) OccurredAt() time.Time { return m.At }

// meta returns the EventMeta itself, through the struct that embeds it.
func (m *EventMeta) meta() *EventMeta { return m }

// Aggregate is a pointer to a type that embeds a [Root], which is the
// only way to implement it. Repositories and [Track] accept it. It asks
// for no other method, so an aggregate may have an ID method or field of
// its own, such as one of type uuid.UUID; [IDOf] and [VersionOf] read the
// Root's whatever the aggregate declares.
type Aggregate interface {
	root() *Root
}

// IDOf returns the ID in a's [Root], the one its events carry, even when
// a declares an ID of its own that shadows [Root.ID].
func IDOf(a Aggregate) string { return a.root().id }

// VersionOf returns the version in a's [Root], even when a declares a
// Version of its own that shadows [Root.Version].
func VersionOf(a Aggregate) int64 { return a.root().version }

// Root is the base of an aggregate: its ID, its version for optimistic
// concurrency, and the domain events it recorded since it was last saved.
// Embed it by value in the aggregate's struct and use the aggregate by
// pointer:
//
//	type Order struct {
//		writ.Root
//		status string
//	}
//
//	func PlaceOrder(id string, total int64) *Order {
//		o := &Order{Root: writ.NewRoot(id), status: "placed"}
//		o.Record(&OrderPlaced{Name: "order.placed", Total: total})
//		return o
//	}
//
// Root is not safe for concurrent use; an aggregate belongs to one command
// at a time.
//
// Root's ID, Version and Next methods are promoted to the aggregate. An
// aggregate may declare its own ID, such as a uuid.UUID field or method,
// which shadows Root's: keep the same ID in the Root, as a string
// (NewRoot(id.String())), and read it with [IDOf], or o.Root.ID(). The
// methods have pointer receivers, like the [Aggregate] interface, so call
// them on a *T.
type Root struct {
	id      string
	version int64
	events  []Event
}

// NewRoot returns the root of a new aggregate, at version zero.
func NewRoot(id string) Root { return Root{id: id} }

// LoadRoot returns the root of an aggregate that a repository read at
// version.
func LoadRoot(id string, version int64) Root { return Root{id: id, version: version} }

// ID returns the aggregate's ID.
func (r *Root) ID() string { return r.id }

// Version returns the version the aggregate was loaded or last saved at.
// Zero means it was never saved. A repository writes only where the stored
// row still has this version.
func (r *Root) Version() int64 { return r.version }

// Next returns the version the aggregate has once saved, one above
// Version. A repository writes it, guarded by Version:
//
//	INSERT INTO orders (id, status, version) VALUES ($1, $2, 1)          -- Version() == 0
//	UPDATE orders SET status = $2, version = $3 WHERE id = $1 AND version = $4
//	-- $3 = o.Next(), $4 = o.Version(); no row updated: writ.Conflict("order", id, o.Version())
func (r *Root) Next() int64 { return r.version + 1 }

// Record adds e to the events that the aggregate hands over when it is
// saved. If e is a pointer to a struct that embeds [EventMeta], Record
// fills in what the meta leaves empty: the aggregate ID, the version,
// [Root.Next], and the time, from time.Now. Set At in the domain method to
// use another clock.
func (r *Root) Record(e Event) {
	if m, ok := e.(interface{ meta() *EventMeta }); ok {
		meta := m.meta()
		if meta.Aggregate == "" {
			meta.Aggregate = r.id
		}
		if meta.Version == 0 {
			meta.Version = r.Next()
		}
		if meta.At.IsZero() {
			meta.At = time.Now()
		}
	}
	r.events = append(r.events, e)
}

// PullEvents returns the events recorded since the aggregate was last
// saved and forgets them. [Track] calls it; call it yourself to inspect a
// domain method's events in a unit test.
func (r *Root) PullEvents() []Event {
	events := r.events
	r.events = nil
	return events
}

func (r *Root) root() *Root { return r }

// Track records that a repository saved a, in the transaction of ctx: it
// moves a to [Root.Next] and passes the events it recorded to the
// [Collector] in ctx, if any, which hands them on once the command
// succeeds. A repository calls it after each successful write:
//
//	func (r *Orders) Save(ctx context.Context, o *Order) error {
//		// INSERT, or UPDATE ... WHERE id = $1 AND version = o.Version()
//		writ.Track(ctx, o)
//		return nil
//	}
//
// Events of an aggregate that is changed but never saved are never
// published, like the change itself.
func Track(ctx context.Context, a Aggregate) {
	r := a.root()
	r.version++
	Raise(ctx, r.PullEvents()...)
}

// Raise passes events to the [Collector] in ctx, for events that no
// aggregate records, such as one about a batch. Like [Root.Record], it
// sets the time of an event that embeds [EventMeta], is passed by pointer
// and has no At yet; the aggregate ID, if any, is the caller's to set.
// Without a collector, the events are dropped; [Collecting] tells whether
// ctx has one.
func Raise(ctx context.Context, events ...Event) {
	for _, e := range events {
		if m, ok := e.(interface{ meta() *EventMeta }); ok && m.meta().At.IsZero() {
			m.meta().At = time.Now()
		}
	}
	if c, _ := ctx.Value(collectorKey{}).(*Collector); c != nil && len(events) > 0 {
		c.mu.Lock()
		c.events = append(c.events, events...)
		c.mu.Unlock()
	}
}

// Collector gathers the events of the aggregates that a command saves, for
// a middleware that runs around the command, such as Commit of
// github.com/luminyra/writ/writsql. Each call of the command needs its
// own Collector.
type Collector struct {
	mu     sync.Mutex
	events []Event
}

type collectorKey struct{}

// Collect returns ctx carrying c, for [Track] and [Raise].
func Collect(ctx context.Context, c *Collector) context.Context {
	return context.WithValue(ctx, collectorKey{}, c)
}

// Collecting reports whether ctx carries a [Collector], that is whether
// [Track] and [Raise] hand events on instead of dropping them. A
// repository or a test can check it to catch a command that saves
// aggregates without an event-handling layer.
func Collecting(ctx context.Context) bool {
	c, _ := ctx.Value(collectorKey{}).(*Collector)
	return c != nil
}

// Take returns the events collected so far, in the order they were
// tracked, and forgets them.
func (c *Collector) Take() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	events := c.events
	c.events = nil
	return events
}
