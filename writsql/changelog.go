package writsql

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"

	"github.com/luminyra/cask"
)

// ChangeLogConfig configures a [ChangeLog].
type ChangeLogConfig struct {
	// Name identifies the log in its database, such as "shop.changes": on
	// PostgreSQL it is the key of the advisory lock that orders the changes.
	// Every writer of the log must use the same one.
	Name string
	// Table defaults to writ_changes, Sequence to writ_change_seq and Cursors
	// to writ_change_cursor. Use the same names when applying
	// [ChangeLog.Schema]. A PostgreSQL sequence of your own must not CACHE
	// more than one number, or they are given out of order. A log that is
	// only read can name a view with the columns of the table instead.
	Table, Sequence, Cursors string
}

// Change is the latest change of one thing that a principal sees.
type Change struct {
	// Principal is who sees the thing, such as a user.
	Principal string
	// Kind and ID name the thing, such as "order" and "o-1".
	Kind, ID string
	// Removed says that the principal does not see it anymore.
	Removed bool
	// Seq is the number of the change, higher than those before it.
	Seq int64
}

// ChangeLog numbers what changed for whom in a read model, so that a client
// that stores the number of the last change it has seen can ask for what
// came after: the log behind a Sync call. It keeps one row for each principal
// and thing, with the number of its latest change, so it grows with what
// people see and not with how often that changes.
//
// The projection that keeps the read model records the changes in its
// transaction, with [ChangeLog.Record]. A lock orders the transactions that
// record, so that their changes commit in the order of their numbers, and a
// reader that goes on after the highest number it has seen skips none. The
// writers of one log therefore run one after the other: keep their
// transactions short.
//
// [ChangeLog.After] reads what changed for one principal, and
// [ChangeLog.Follow] gives every change to a function, such as one that tells
// connected devices to sync.
type ChangeLog struct {
	db  *cask.DB
	cfg ChangeLogConfig

	lock, bump, record  string
	after               string
	follow, hold, start string
	move                string
}

// NewChangeLog returns the change log of cfg in db. Create its tables with
// [ChangeLog.CreateTables], or add [ChangeLog.Schema] to your migrations.
// PostgreSQL and SQLite are supported.
func NewChangeLog(db *cask.DB, cfg ChangeLogConfig) (*ChangeLog, error) {
	switch {
	case db == nil:
		return nil, errors.New("writsql: a change log needs a database")
	case cfg.Name == "":
		return nil, errors.New("writsql: a change log needs a name")
	}
	l := &ChangeLog{db: db}
	for _, name := range []struct {
		value    *string
		fallback string
		limit    int
	}{
		{&cfg.Table, "writ_changes", 63 - len("_by_principal")},
		{&cfg.Sequence, "writ_change_seq", 63},
		{&cfg.Cursors, "writ_change_cursor", 63},
	} {
		if *name.value == "" {
			*name.value = name.fallback
		}
		if _, _, err := cask.SplitName(*name.value, name.limit); err != nil {
			return nil, fmt.Errorf("writsql: change log: %w", err)
		}
	}
	l.cfg = cfg
	l.after = "SELECT principal, kind, entity_id AS id, removed, seq FROM " + cfg.Table +
		" WHERE principal = @principal AND seq > @seq ORDER BY seq LIMIT @limit"
	l.follow = "SELECT principal, kind, entity_id AS id, removed, seq FROM " + cfg.Table +
		" WHERE seq > @seq ORDER BY seq LIMIT @limit"
	l.start = "INSERT INTO " + cfg.Cursors + " (name, seq) SELECT @name, COALESCE(MAX(seq), 0) FROM " + cfg.Table +
		" WHERE TRUE ON CONFLICT (name) DO NOTHING"
	l.move = "UPDATE " + cfg.Cursors + " SET seq = @seq WHERE name = @name"
	insert := "INSERT INTO " + cfg.Table + " (principal, kind, entity_id, seq, removed) "
	replace := " ON CONFLICT (principal, kind, entity_id) DO UPDATE SET seq = EXCLUDED.seq, removed = EXCLUDED.removed"
	switch d := db.Dialect(); {
	case d.Is(cask.Postgres):
		l.lock = "SELECT pg_advisory_xact_lock(hashtext(@name))"
		// The rows are numbered as they come out of the join, which waits for
		// the lock first.
		l.record = "WITH held AS MATERIALIZED (" + l.lock + ") " + insert +
			"SELECT c.principal, c.kind, c.id, nextval('" + cfg.Sequence + "'), c.removed" +
			" FROM held, json_to_recordset(@changes::json) AS c (principal TEXT, kind TEXT, id TEXT, removed BOOLEAN)" + replace
		l.hold = "SELECT seq FROM " + cfg.Cursors + " WHERE name = @name FOR UPDATE SKIP LOCKED"
	case d.Is(cask.SQLite):
		// A transaction that has written holds SQLite's only write lock.
		l.bump = "INSERT INTO " + cfg.Sequence + " (id, seq) VALUES (1, @count) ON CONFLICT (id) DO UPDATE SET seq = seq + EXCLUDED.seq RETURNING seq"
		l.record = insert + "SELECT value ->> 'principal', value ->> 'kind', value ->> 'id', @seq + key + 1, value ->> 'removed'" +
			" FROM json_each(@changes) WHERE TRUE" + replace
		l.hold = "UPDATE " + cfg.Cursors + " SET seq = seq WHERE name = @name RETURNING seq"
	default:
		return nil, errors.New("writsql: change logs support PostgreSQL and SQLite, not " + d.Name())
	}
	return l, nil
}

// Schema returns the idempotent DDL of the log's tables, one statement per
// element.
func (l *ChangeLog) Schema() []string {
	schema, table, _ := cask.SplitName(l.cfg.Table, 0)
	// PostgreSQL makes an index in the schema of its table, and SQLite wants
	// the schema before the index.
	index, on := table, l.cfg.Table
	sequence := "CREATE SEQUENCE IF NOT EXISTS " + l.cfg.Sequence
	if l.db.Dialect().Is(cask.SQLite) {
		sequence = "CREATE TABLE IF NOT EXISTS " + l.cfg.Sequence + " (id INTEGER PRIMARY KEY CHECK (id = 1), seq INTEGER NOT NULL)"
		if on = table; schema != "" {
			index = schema + "." + table
		}
	}
	return []string{
		sequence,
		"CREATE TABLE IF NOT EXISTS " + l.cfg.Table + " (principal TEXT NOT NULL, kind TEXT NOT NULL, entity_id TEXT NOT NULL," +
			" seq BIGINT NOT NULL, removed BOOLEAN NOT NULL DEFAULT FALSE, PRIMARY KEY (principal, kind, entity_id))",
		"CREATE INDEX IF NOT EXISTS " + index + "_by_principal ON " + on + " (principal, seq)",
		"CREATE INDEX IF NOT EXISTS " + index + "_by_seq ON " + on + " (seq)",
		"CREATE TABLE IF NOT EXISTS " + l.cfg.Cursors + " (name TEXT PRIMARY KEY, seq BIGINT NOT NULL)",
	}
}

// CreateTables runs the statements of [ChangeLog.Schema], in the transaction
// in ctx if there is one. Prefer a migration in production: processes that
// create the tables at the same moment can fail on PostgreSQL.
func (l *ChangeLog) CreateTables(ctx context.Context) error {
	for _, stmt := range l.Schema() {
		if _, err := l.db.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("writsql: create tables: %w", err)
		}
	}
	return nil
}

// Lock makes the other transactions that record in the log wait until the one
// in ctx ends. Record does so by itself. Call Lock first in a transaction that
// reads who sees a thing, changes it and reads again, so that no other
// projection changes that in between. It fails without a transaction.
func (l *ChangeLog) Lock(ctx context.Context) error {
	if l.db.TxOf(ctx) == nil {
		return errors.New("writsql: ChangeLog.Lock needs a transaction")
	}
	if l.lock == "" {
		_, err := l.number(ctx, 0)
		return err
	}
	_, err := l.db.Exec(ctx, l.lock, cask.Args{"name": l.cfg.Name})
	return err
}

// number takes count numbers on SQLite and returns the one before them.
func (l *ChangeLog) number(ctx context.Context, count int) (int64, error) {
	last, err := l.db.List[int64](ctx, l.bump, cask.Args{"count": count})
	if err != nil {
		return 0, err
	}
	return last[0] - int64(count), nil
}

// Record numbers a change of the thing kind and id: for each of after, who
// see it now, and as removed for those of before, who saw it, that are not in
// after. For a thing that changed for the same people, before can be nil; for
// one that is gone, after is nil. Principals may repeat, and empty ones are
// left out.
//
// It joins the transaction in ctx, such as the one in which a [Projection]
// calls its Apply, and holds the log's lock until that ends.
func (l *ChangeLog) Record(ctx context.Context, kind, id string, before, after []string) error {
	changes := make([]Change, 0, len(before)+len(after))
	for _, p := range before {
		changes = append(changes, Change{Principal: p, Kind: kind, ID: id, Removed: true})
	}
	for _, p := range after {
		changes = append(changes, Change{Principal: p, Kind: kind, ID: id})
	}
	return l.RecordAll(ctx, changes)
}

// RecordAll numbers many changes in one statement, such as those of all the
// things that somebody sees from now on. It ignores their Seq. Of several
// changes of a thing for a principal, the last counts, and those without a
// principal are left out.
func (l *ChangeLog) RecordAll(ctx context.Context, changes []Change) error {
	type key struct{ principal, kind, id string }
	type row struct {
		Principal string `json:"principal"`
		Kind      string `json:"kind"`
		ID        string `json:"id"`
		Removed   bool   `json:"removed"`
	}
	rows := make([]row, 0, len(changes))
	at := make(map[key]int, len(changes))
	for _, c := range changes {
		k := key{c.Principal, c.Kind, c.ID}
		i, ok := at[k]
		switch {
		case c.Principal == "":
		case ok:
			rows[i].Removed = c.Removed
		default:
			at[k] = len(rows)
			rows = append(rows, row{c.Principal, c.Kind, c.ID, c.Removed})
		}
	}
	if len(rows) == 0 {
		return nil
	}
	body, err := json.Marshal(rows)
	if err != nil {
		return fmt.Errorf("writsql: record changes: %w", err)
	}
	args := cask.Args{"name": l.cfg.Name, "changes": string(body)}
	if l.bump == "" {
		_, err := l.db.Exec(ctx, l.record, args)
		return err
	}
	return l.db.Tx(ctx, func(ctx context.Context) error {
		seq, err := l.number(ctx, len(rows))
		if err != nil {
			return err
		}
		_, err = l.db.Exec(ctx, l.record, cask.Args{"seq": seq, "changes": args["changes"]})
		return err
	})
}

// After returns what changed for principal after the change numbered seq, in
// the order of the numbers and limit changes at most: with a seq of zero,
// everything. Fewer than limit are all there are. The client stores the Seq
// of the last one and passes it the next time.
//
// Read each thing as it is now. One that the principal no longer sees by
// then has been removed since; its own change follows.
func (l *ChangeLog) After(ctx context.Context, principal string, seq int64, limit int) ([]Change, error) {
	if limit < 1 {
		return nil, errors.New("writsql: a change log is read with a positive limit")
	}
	return l.db.List[Change](ctx, l.after, cask.Args{"principal": principal, "seq": seq, "limit": limit})
}

// Follow gives fn the changes for everybody that it has not seen, in the order
// of their numbers and limit changes at a time, until there are none, and
// returns how many. Call it regularly, such as every second with tick, for an
// effect that follows the commit of a change, such as telling the connected
// devices of its principals to sync.
//
// The log keeps the position of each name, which the replicas of a service
// share. While one of them is in Follow, it returns 0 in the others. The
// position moves once fn returns nil; after an error, or a crash, the next
// Follow gives the same changes again, as long as no newer ones replaced them.
// The first Follow of a name starts at the end of the log and gives fn nothing
// of the past.
//
// fn runs in the transaction that holds the position, so bound what it waits
// for. On SQLite nothing else is written meanwhile.
func (l *ChangeLog) Follow(ctx context.Context, name string, limit int, fn func(ctx context.Context, changes []Change) error) (int, error) {
	if name == "" || limit < 1 || fn == nil {
		return 0, errors.New("writsql: following a change log needs a name, a positive limit and a function")
	}
	total := 0
	for {
		n := 0
		err := l.db.Tx(ctx, func(ctx context.Context) error {
			var err error
			n, err = l.follower(ctx, name, limit, fn)
			return err
		})
		if err != nil {
			return total, err
		}
		if total += n; n < limit {
			return total, nil
		}
	}
}

// follower gives fn one batch and moves the position of name past it.
func (l *ChangeLog) follower(ctx context.Context, name string, limit int, fn func(context.Context, []Change) error) (int, error) {
	position, err := l.db.List[int64](ctx, l.hold, cask.Args{"name": name})
	if err != nil {
		return 0, err
	}
	if len(position) == 0 {
		// Another replica holds the position, or there is none yet.
		_, err := l.db.Exec(ctx, l.start, cask.Args{"name": name})
		return 0, err
	}
	changes, err := l.db.List[Change](ctx, l.follow, cask.Args{"seq": position[0], "limit": limit})
	if err != nil || len(changes) == 0 {
		return 0, err
	}
	n, last := len(changes), changes[len(changes)-1].Seq
	if err := fn(ctx, changes); err != nil {
		return 0, err
	}
	_, err = l.db.Exec(ctx, l.move, cask.Args{"name": name, "seq": last})
	return n, err
}
