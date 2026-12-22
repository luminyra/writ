package writsql

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ"
)

// Headers that [Outbox] and [Commit] set on every message they stage,
// unless the [Mapper] set them or [WithoutHeaders] is given, and that a
// [Projection] reads.
const (
	// HeaderEvent is the domain event's name.
	HeaderEvent = "writ-event"
	// HeaderAggregate is the ID of the aggregate the event happened to.
	HeaderAggregate = "writ-aggregate"
	// HeaderVersion is the aggregate's version after the command, in
	// decimal.
	HeaderVersion = "writ-version"
	// HeaderPending lists the topics, separated by spaces, of the messages
	// staged after this one for the same aggregate and version. The last of
	// them, like the only message of a version, has no such header.
	HeaderPending = "writ-pending"
)

// Mapper turns a domain event into the integration messages that other
// services, and projections, receive. It returns no message for an event
// that stays internal. It runs inside the command's transaction, which
// ctx carries, so it can read in it through cask's db.Conn(ctx); ctx also
// carries the command's trace, for a mapper that injects it into the
// headers. It runs again if the transaction is retried, so it must not
// write.
//
// [Outbox] fills in what the messages leave empty: the key, which keeps
// one aggregate's messages in order, is the aggregate ID, the time is the
// event's, and, unless [WithoutHeaders] is given, the writ-* headers name
// the event, the aggregate and its version, and what is still to come of
// that version.
type Mapper func(ctx context.Context, e writ.Event) ([]dove.Message, error)

// Commit runs each call of a command in a transaction of db, and stages
// the integration messages of the domain events that the command's
// aggregates recorded in box, in the same transaction. Repositories pass
// those events on with [writ.Track] as they save. When the command
// returns an error, the transaction rolls back with its messages; when it
// commits, the messages are in the outbox table, and box's relay sends
// them even if the program crashes right after the commit. Commit wakes the
// relays of box after the commit.
//
// box must stage in the database of db: build it with outbox.New(db.Pool(),
// ...). A call whose context already carries a transaction of db joins it,
// and its messages commit with the outer transaction. cask retries a
// transaction that failed to serialize, which runs the command and m again.
//
// Commit(db, box, m, opts...) is CommitTo(db, Outbox(db, box, m, opts...)).
func Commit(db *cask.DB, box *outbox.Outbox, m Mapper, opts ...Option) writ.Middleware {
	return CommitTo(db, Outbox(db, box, m, opts...))
}

// Sink is writ.Sink: it takes the domain events of a command inside the
// command's transaction. [Outbox] is a Sink.
type Sink = writ.Sink

// CommitTo is writ.CommitTo: it runs each call of a command in a
// transaction of tx and hands the events its aggregates recorded to each
// sink in it. It is here so that writsql's sinks and the middleware that
// runs them are found together.
func CommitTo(tx writ.Transactor, sinks ...Sink) writ.Middleware {
	return writ.CommitTo(tx, sinks...)
}

// Option configures [Outbox] and [Commit].
type Option func(*outboxConfig)

type outboxConfig struct {
	headers bool
}

// WithoutHeaders stops the outbox from adding the writ-* headers to the
// messages it stages, for an outbox whose messages leave the service with
// a contract of their own. A [Projection] needs the headers, so don't use
// it for an outbox that projections read.
func WithoutHeaders() Option {
	return func(c *outboxConfig) { c.headers = false }
}

// Outbox returns a [Sink] that maps each event with m and stages the
// messages in box, in the command's transaction of db, and wakes box's
// relays after the commit. It fills in what the messages leave empty, as
// [Mapper] describes. Several Outbox sinks can share one command, each
// with its own box and mapper, such as one for work the service queues for
// itself and one for the events other services receive.
func Outbox(db *cask.DB, box *outbox.Outbox, m Mapper, opts ...Option) Sink {
	if db == nil || box == nil || m == nil {
		panic("writsql: Outbox needs a database, an outbox and a mapper")
	}
	cfg := outboxConfig{headers: true}
	for _, opt := range opts {
		opt(&cfg)
	}
	publisher := box.TxPublisher(db.TxOf)
	return func(ctx context.Context, events []writ.Event) error {
		msgs, err := messages(ctx, m, events, cfg.headers)
		if err != nil || len(msgs) == 0 {
			return err
		}
		if err := publisher.Publish(ctx, msgs...); err != nil {
			return err
		}
		db.AfterCommit(ctx, func(context.Context) { box.Wake() })
		return nil
	}
}

// messages maps events and fills in the defaults of each message.
func messages(ctx context.Context, m Mapper, events []writ.Event, withHeaders bool) ([]dove.Message, error) {
	var out []dove.Message
	for _, e := range events {
		msgs, err := m(ctx, e)
		if err != nil {
			return nil, err
		}
		for _, msg := range msgs {
			if msg.Topic == "" {
				return nil, errors.New("writsql: the message of event " + e.EventName() + " has no topic")
			}
			if msg.Key == "" {
				msg.Key = e.AggregateID()
			}
			if msg.Time.IsZero() {
				msg.Time = e.OccurredAt()
			}
			if !withHeaders {
				out = append(out, msg)
				continue
			}
			headers := make(map[string]string, len(msg.Headers)+3)
			headers[HeaderEvent] = e.EventName()
			headers[HeaderAggregate] = e.AggregateID()
			if v := e.AggregateVersion(); v > 0 {
				headers[HeaderVersion] = strconv.FormatInt(v, 10)
			}
			maps.Copy(headers, msg.Headers)
			msg.Headers = headers
			out = append(out, msg)
		}
	}
	if withHeaders {
		markPending(out)
	}
	return out, nil
}

// markPending sets HeaderPending on the messages that others of the same
// aggregate and version follow, so that a Projection knows when it has
// applied the whole version.
func markPending(msgs []dove.Message) {
	type change struct{ aggregate, version string }
	later := make(map[change][]string)
	for _, msg := range slices.Backward(msgs) {
		c := change{msg.Headers[HeaderAggregate], msg.Headers[HeaderVersion]}
		if c.aggregate == "" || c.version == "" {
			continue
		}
		topics := later[c]
		if _, set := msg.Headers[HeaderPending]; !set && len(topics) > 0 {
			msg.Headers[HeaderPending] = strings.Join(topics, " ")
		}
		if !slices.Contains(topics, msg.Topic) {
			later[c] = append(topics, msg.Topic)
		}
	}
}
