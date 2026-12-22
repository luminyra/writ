package writsql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/errs"
	"github.com/luminyra/writ"
)

// ErrBehind reports that a projection had not applied the version that
// [Projection.Wait] waited for when the wait ended. It carries the code
// WRIT_BEHIND. The read model is older than the caller's write: serve it
// anyway, marked as stale, or ask the caller to retry.
var ErrBehind = errs.Sentinel("writsql: projection is behind", errs.Code.Attr("WRIT_BEHIND"))

// errMaxWait is the cause of a Wait that ran out of MaxWait, which is not
// the caller's deadline.
var errMaxWait = errors.New("writsql: MaxWait elapsed")

// Attribute keys of the errors that Wait returns.
const (
	// ProjectionKey is the projection's name.
	ProjectionKey errs.Key[string] = "writ.projection"
	// AppliedKey is the version the projection had applied.
	AppliedKey errs.Key[int64] = "writ.applied"
)

// Apply updates a read model with one message. It runs in a transaction
// that its context carries, so writes through db.Conn(ctx) or db.Tx join
// it, and it rolls back with them when Apply returns an error. A message
// that is redelivered after Apply committed is not applied again.
type Apply func(ctx context.Context, msg dove.Message) error

// ProjectionConfig configures a [Projection].
type ProjectionConfig struct {
	// Name identifies the projection. It is the deduplication group and the
	// key of its positions, so keep it stable, such as "orders.summary".
	Name string
	// Table defaults to writ_projection. Use the same name when applying
	// [Projection.Schema].
	Table string
	// Dedup sets how long a delivery's lease and its completed ID are kept
	// in box's deduplication table; Group is ignored. The zero value keeps a
	// lease for a minute and a completed ID for a day.
	Dedup dove.DedupConfig
	// Poll is the interval at which Wait reads the position. Zero selects
	// 50ms. Wait is also woken at once when this process applies a message.
	Poll time.Duration
	// MaxWait bounds every Wait, whatever its context's deadline. Zero
	// selects five seconds.
	MaxWait time.Duration
}

// Projection keeps a read model up to date from the messages that
// [Commit] staged, idempotently, and records the version of each
// aggregate it has applied, so that a query can wait for the caller's own
// write.
//
// Its [Projection.Handler] runs each message in a transaction of db, in
// which Apply updates the read model, the aggregate's position moves to
// the message's version, and the message is marked as handled in box's
// deduplication table. Either all three commit or none does. A message
// whose version is older than the aggregate's position is acknowledged
// without being applied.
//
// When a command staged several messages for one version, the position
// moves with the last of them that the projection's subscription receives,
// as [HeaderPending] and the topic that dove.FromContext reports tell. A
// handler called without a dove.Consumer counts messages on every topic. A
// message without the header completes its version.
//
// Consume a projection's topics with dove.OrderByKey, so that the
// messages of one aggregate are applied in the order they were written,
// and with one subscription, such as to "shop.orders.>": nothing orders the
// messages of separate ones. Commit keys every message by its aggregate ID.
type Projection struct {
	name    string
	db      *cask.DB
	handler dove.Handler
	cfg     ProjectionConfig
	ensure  string
	lock    string
	advance string
	read    string

	mu      sync.Mutex
	applied chan struct{} // closed and replaced when this process commits a message
}

// NewProjection returns a projection that applies messages to a read
// model in db with apply. box records the handled messages in db: build it
// with outbox.New(db.Pool(), ...), and apply its Schema. Create the
// projection's table with [Projection.CreateTables], or add
// [Projection.Schema] to your migrations. PostgreSQL and SQLite are supported.
func NewProjection(db *cask.DB, box *outbox.Outbox, cfg ProjectionConfig, apply Apply) (*Projection, error) {
	switch {
	case db == nil || box == nil || apply == nil:
		return nil, errors.New("writsql: a projection needs a database, an outbox and an apply function")
	case cfg.Name == "":
		return nil, errors.New("writsql: a projection needs a name")
	case cfg.Poll < 0 || cfg.MaxWait < 0:
		return nil, errors.New("writsql: negative projection interval")
	}
	if cfg.Table == "" {
		cfg.Table = "writ_projection"
	}
	if _, _, err := cask.SplitName(cfg.Table, 0); err != nil {
		return nil, fmt.Errorf("writsql: projection table: %w", err)
	}
	if cfg.Poll == 0 {
		cfg.Poll = 50 * time.Millisecond
	}
	if cfg.MaxWait == 0 {
		cfg.MaxWait = 5 * time.Second
	}
	p := &Projection{name: cfg.Name, db: db, cfg: cfg, applied: make(chan struct{})}
	t := cfg.Table
	d := db.Dialect()
	lock := ""
	switch {
	case d.Is(cask.Postgres):
		lock = " FOR UPDATE"
	case d.Is(cask.SQLite): // serializes writers, so the row needs no lock
	default:
		return nil, errors.New("writsql: projections support PostgreSQL and SQLite, not " + d.Name())
	}
	p.ensure = d.Rebind("INSERT INTO " + t + " (projection, aggregate, version) VALUES (?, ?, 0) ON CONFLICT (projection, aggregate) DO NOTHING")
	p.read = d.Rebind("SELECT version FROM " + t + " WHERE projection = ? AND aggregate = ?")
	p.lock = p.read + lock
	p.advance = d.Rebind("UPDATE " + t + " SET version = ? WHERE projection = ? AND aggregate = ?")
	dedup := cfg.Dedup
	dedup.Group = cfg.Name
	p.handler = dove.Dedup(outbox.DedupStore(box), dedup)(func(ctx context.Context, msg dove.Message) error {
		return p.handle(ctx, msg, apply)
	})
	return p, nil
}

// Schema returns the idempotent DDL of the projection's position table,
// one statement per element. Every projection in a database can share the
// table.
func (p *Projection) Schema() []string {
	return []string{"CREATE TABLE IF NOT EXISTS " + p.cfg.Table +
		" (projection VARCHAR(200) NOT NULL, aggregate VARCHAR(200) NOT NULL, version BIGINT NOT NULL," +
		" PRIMARY KEY (projection, aggregate))"}
}

// CreateTables runs the statements of [Projection.Schema], in the
// transaction in ctx if there is one. Prefer a migration in production:
// processes that create the table at the same moment can fail on PostgreSQL.
func (p *Projection) CreateTables(ctx context.Context) error {
	for _, stmt := range p.Schema() {
		if _, err := p.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("writsql: create tables: %w", err)
		}
	}
	return nil
}

// Name returns the projection's name.
func (p *Projection) Name() string { return p.name }

// Handler returns the handler to consume the projection's topics with,
// such as with dove.NewConsumer. It deduplicates messages by ID, so it
// needs messages with IDs, as the outbox relay sends them.
func (p *Projection) Handler() dove.Handler { return p.handler }

func (p *Projection) handle(ctx context.Context, msg dove.Message, apply Apply) error {
	aggregate := msg.Headers[HeaderAggregate]
	version, err := messageVersion(msg)
	if err != nil {
		return dove.Permanent(err)
	}
	return p.db.Tx(ctx, func(ctx context.Context) error {
		tx := p.db.TxOf(ctx)
		if aggregate != "" && version > 0 {
			// Inserting the row first locks it on PostgreSQL even for the
			// first message of an aggregate.
			if _, err := tx.ExecContext(ctx, p.ensure, p.name, aggregate); err != nil {
				return err
			}
			var current int64
			if err := tx.QueryRowContext(ctx, p.lock, p.name, aggregate).Scan(&current); err != nil {
				return err
			}
			// Several events of one command share a version, so only an
			// older version is a replay.
			if version < current {
				return outbox.CompleteTx(ctx, tx, "")
			}
			if version > current && completes(ctx, msg) {
				if _, err := tx.ExecContext(ctx, p.advance, version, p.name, aggregate); err != nil {
					return err
				}
			}
		}
		if err := apply(ctx, msg); err != nil {
			return err
		}
		p.db.AfterCommit(ctx, func(context.Context) { p.notify() })
		return outbox.CompleteTx(ctx, tx, "")
	})
}

// completes reports whether msg is the last message of its version that the
// projection receives: none of the topics still pending is one that its
// subscription delivers. Without a known subscription, any may be.
func completes(ctx context.Context, msg dove.Message) bool {
	pending := strings.Fields(msg.Headers[HeaderPending])
	info, _ := dove.FromContext(ctx)
	if info.Topic == "" {
		return len(pending) == 0
	}
	return !slices.ContainsFunc(pending, func(topic string) bool { return matches(info.Topic, topic) })
}

// matches reports whether a subscription to pattern receives topic. As in
// NATS, "*" stands for one segment between dots and a final ">" for one or
// more; a backend without wildcards subscribes to the topic itself.
func matches(pattern, topic string) bool {
	if pattern == topic {
		return true
	}
	want, got := strings.Split(pattern, "."), strings.Split(topic, ".")
	for i, segment := range want {
		switch {
		case i >= len(got):
			return false
		case segment == ">" && i == len(want)-1:
			return true
		case segment != "*" && segment != got[i]:
			return false
		}
	}
	return len(want) == len(got)
}

// messageVersion reads the writ-version header, or zero.
func messageVersion(msg dove.Message) (int64, error) {
	s, ok := msg.Headers[HeaderVersion]
	if !ok {
		return 0, nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v < 0 {
		return 0, errors.New("writsql: invalid " + HeaderVersion + " header " + strconv.Quote(s))
	}
	return v, nil
}

// notify wakes the waiters of this process.
func (p *Projection) notify() {
	p.mu.Lock()
	close(p.applied)
	p.applied = make(chan struct{})
	p.mu.Unlock()
}

func (p *Projection) changed() <-chan struct{} {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.applied
}

// Version returns the version of aggregate that the projection has
// applied in full, zero when it has applied none.
func (p *Projection) Version(ctx context.Context, aggregate string) (int64, error) {
	var v int64
	err := p.db.Conn(ctx).QueryRowContext(ctx, p.read, p.name, aggregate).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return v, err
}

// Wait returns once the projection has applied every message of version of
// aggregate, or of a later one, so that a query reads the caller's own write. A command
// returns the version its aggregate reached, writ.Root.Version after the
// save, and the client passes it to the query that follows. Wait returns
// at once for a version of zero or less.
//
// Wait reads the position every Poll, and as soon as this process applies
// a message. It gives up after MaxWait, or when ctx ends, with an error
// matching [ErrBehind]; when ctx ends, the error also matches ctx's error
// cause, such as [context.DeadlineExceeded], which an error after MaxWait
// does not. Call it before the query opens a transaction.
func (p *Projection) Wait(ctx context.Context, aggregate string, version int64) error {
	if version <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeoutCause(ctx, p.cfg.MaxWait, errMaxWait)
	defer cancel()
	timer := time.NewTimer(p.cfg.Poll)
	defer timer.Stop()
	for {
		changed := p.changed()
		applied, err := p.Version(ctx, aggregate)
		if err == nil && applied >= version {
			return nil
		}
		if err != nil && ctx.Err() == nil {
			return err
		}
		timer.Reset(p.cfg.Poll)
		select {
		case <-timer.C:
		case <-changed:
		case <-ctx.Done():
			return errs.Wrap(fmt.Errorf("%w: %w", ErrBehind, context.Cause(ctx)), "wait for "+aggregate+" at version "+strconv.FormatInt(version, 10),
				ProjectionKey.Attr(p.name), writ.IDKey.Attr(aggregate), writ.VersionKey.Attr(version), AppliedKey.Attr(applied))
		}
	}
}
