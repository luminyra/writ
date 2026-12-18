package writsql

import (
	"context"
	"errors"
	"maps"
	"strconv"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ"
)

// Headers that [Commit] sets on every message it stages, unless the
// [Mapper] set them, and that a [Projection] reads.
const (
	// HeaderEvent is the domain event's name.
	HeaderEvent = "writ-event"
	// HeaderAggregate is the ID of the aggregate the event happened to.
	HeaderAggregate = "writ-aggregate"
	// HeaderVersion is the aggregate's version after the command, in
	// decimal.
	HeaderVersion = "writ-version"
)

// Mapper turns a domain event into the integration messages that other
// services, and projections, receive. It returns no message for an event
// that stays internal. It runs inside the command's transaction, and again
// if the transaction is retried, so it must have no side effects.
//
// [Commit] fills in what the messages leave empty: the key, which keeps
// one aggregate's messages in order, is the aggregate ID, the time is the
// event's, and the writ-* headers name the event, the aggregate and its
// version.
type Mapper func(writ.Event) ([]dove.Message, error)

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
func Commit(db *cask.DB, box *outbox.Outbox, m Mapper) writ.Middleware {
	if db == nil || box == nil || m == nil {
		panic("writsql: Commit needs a database, an outbox and a mapper")
	}
	publisher := box.TxPublisher(db.TxOf)
	return func(ctx context.Context, _ writ.Call, next func(context.Context) error) error {
		return db.Tx(ctx, func(ctx context.Context) error {
			var c writ.Collector
			if err := next(writ.Collect(ctx, &c)); err != nil {
				return err
			}
			msgs, err := messages(m, c.Take())
			if err != nil || len(msgs) == 0 {
				return err
			}
			if err := publisher.Publish(ctx, msgs...); err != nil {
				return err
			}
			db.AfterCommit(ctx, func(context.Context) { box.Wake() })
			return nil
		})
	}
}

// messages maps events and fills in the defaults of each message.
func messages(m Mapper, events []writ.Event) ([]dove.Message, error) {
	var out []dove.Message
	for _, e := range events {
		msgs, err := m(e)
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
	return out, nil
}
