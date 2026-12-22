package writsql_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writsql"
	_ "modernc.org/sqlite"
)

func openSQLite(t *testing.T) env {
	t.Helper()
	pool, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "writ.db")+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	t.Cleanup(func() { pool.Close() })
	return setup(t, pool, cask.SQLite, outbox.SQLite, func(int) string { return "?" })
}

func TestSQLite(t *testing.T) { suite(t, openSQLite) }

func TestCommitPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("accepted a nil mapper")
		}
	}()
	e := openSQLite(t)
	writsql.Commit(e.db, e.box, nil)
}

// fakeTx is a Transactor without a database, as in unit tests.
type fakeTx struct{ commits, rollbacks int }

func (f *fakeTx) Tx(ctx context.Context, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		f.rollbacks++
		return err
	}
	f.commits++
	return nil
}

func TestCommitToAnyTransactor(t *testing.T) {
	var tx fakeTx
	var got []string
	sink := func(_ context.Context, events []writ.Event) error {
		for _, e := range events {
			got = append(got, e.EventName())
		}
		return nil
	}
	cmd := writ.NewCommand("tickets.Open", writ.Func[string, struct{}](func(ctx context.Context, name string) (struct{}, error) {
		if name == "" {
			return struct{}{}, errors.New("no name")
		}
		writ.Raise(ctx, &writ.EventMeta{Name: "ticket.opened", Aggregate: name})
		return struct{}{}, nil
	}), writsql.CommitTo(&tx, sink))
	if _, err := cmd.Handle(t.Context(), "t-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := cmd.Handle(t.Context(), ""); err == nil {
		t.Fatal("no error")
	}
	if tx.commits != 1 || tx.rollbacks != 1 || len(got) != 1 || got[0] != "ticket.opened" {
		t.Errorf("commits %d, rollbacks %d, events %v", tx.commits, tx.rollbacks, got)
	}
	for name, f := range map[string]func(){
		"nil transactor": func() { writsql.CommitTo(nil, sink) },
		"no sink":        func() { writsql.CommitTo(&tx) },
		"nil sink":       func() { writsql.CommitTo(&tx, nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			f()
		}()
	}
}

func TestProjectionConfig(t *testing.T) {
	e := openSQLite(t)
	apply := func(context.Context, dove.Message) error { return nil }
	for name, c := range map[string]struct {
		db  *cask.DB
		cfg writsql.ProjectionConfig
		fn  writsql.Apply
	}{
		"no database": {nil, writsql.ProjectionConfig{Name: "p"}, apply},
		"no apply":    {e.db, writsql.ProjectionConfig{Name: "p"}, nil},
		"no name":     {e.db, writsql.ProjectionConfig{}, apply},
		"negative":    {e.db, writsql.ProjectionConfig{Name: "p", Poll: -time.Second}, apply},
		"bad table":   {e.db, writsql.ProjectionConfig{Name: "p", Table: "x; DROP"}, apply},
	} {
		if _, err := writsql.NewProjection(c.db, e.box, c.cfg, c.fn); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	mysql, _ := cask.New(e.db.Pool(), cask.Config{Dialect: cask.MySQL(func(error) cask.Class { return 0 })})
	if _, err := writsql.NewProjection(mysql, e.box, writsql.ProjectionConfig{Name: "p"}, apply); err == nil {
		t.Error("accepted MySQL")
	}
	p, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "p", Table: "app.positions"}, apply)
	if err != nil || p.Name() != "p" || len(p.Schema()) != 1 {
		t.Fatal(err)
	}
}

// A Wait whose read fails returns the error.
func TestWaitReadError(t *testing.T) {
	e := openSQLite(t)
	p, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "p", Table: "missing"}, func(context.Context, dove.Message) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Wait(t.Context(), "o-1", 1); err == nil {
		t.Fatal("no error")
	}
	_ = e.db.Pool().Close()
	if err := p.CreateTables(t.Context()); err == nil {
		t.Fatal("created tables on a closed pool")
	}
}

// MaxWait bounds a Wait whose context has no deadline.
func TestWaitMaxWait(t *testing.T) {
	e := openSQLite(t)
	p, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "p", MaxWait: 30 * time.Millisecond}, func(context.Context, dove.Message) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := p.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := e.db.Tx(t.Context(), p.CreateTables); err != nil { // again, in the caller's transaction
		t.Fatal(err)
	}
	err = p.Wait(context.Background(), "o-1", 1)
	if id, _ := writ.IDKey.From(err); id != "o-1" {
		t.Fatal(err)
	}
}

func TestStorageErrors(t *testing.T) {
	e := openSQLite(t)
	if _, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "p"}, func(context.Context, dove.Message) error { return nil }); err != nil {
		t.Fatal(err)
	}
	pg, _ := cask.New(e.db.Pool(), cask.Config{Dialect: cask.Postgres})
	if _, err := writsql.NewProjection(pg, e.box, writsql.ProjectionConfig{Name: "p"}, func(context.Context, dove.Message) error { return nil }); err != nil {
		t.Fatal(err)
	}

	// A position table that does not exist fails the delivery.
	p, _ := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "p", Table: "missing"}, func(context.Context, dove.Message) error { return nil })
	msg := dove.Message{ID: "m", Topic: "orders", Headers: map[string]string{writsql.HeaderAggregate: "o-1", writsql.HeaderVersion: "1"}}
	if err := p.Handler()(t.Context(), msg); err == nil {
		t.Fatal("no error")
	}

	// An outbox table that does not exist fails the command and rolls it back.
	if _, err := e.db.Pool().Exec("DROP TABLE dove_outbox"); err != nil {
		t.Fatal(err)
	}
	if _, err := command(e, mapper).Handle(t.Context(), setStatus{"o-1", "placed"}); err == nil {
		t.Fatal("no error")
	}
	if _, err := (orders{e}).Load(t.Context(), "o-1"); !errors.Is(err, writ.ErrNotFound) {
		t.Fatal("the order was saved", err)
	}
}
