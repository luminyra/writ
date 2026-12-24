package writsql_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/writ/writsql"
)

// changeLog returns an empty log in e.
func changeLog(t *testing.T, e env, cfg writsql.ChangeLogConfig) *writsql.ChangeLog {
	t.Helper()
	log, err := writsql.NewChangeLog(e.db, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := log.CreateTables(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := e.db.Tx(t.Context(), log.CreateTables); err != nil { // again, in the caller's transaction
		t.Fatal(err)
	}
	for _, table := range []string{cmp.Or(cfg.Table, "writ_changes"), cmp.Or(cfg.Cursors, "writ_change_cursor")} {
		if _, err := e.db.Pool().ExecContext(t.Context(), "DELETE FROM "+table); err != nil {
			t.Fatal(err)
		}
	}
	return log
}

// show is the text of changes without their numbers, which must grow.
func show(t *testing.T, changes []writsql.Change) string {
	t.Helper()
	var out []string
	for i, c := range changes {
		if i > 0 && c.Seq <= changes[i-1].Seq {
			t.Errorf("change %d is numbered %d after %d", i, c.Seq, changes[i-1].Seq)
		}
		s := c.Principal + ":" + c.Kind + "/" + c.ID
		if c.Removed {
			s = "-" + s
		}
		out = append(out, s)
	}
	return strings.Join(out, " ")
}

func changeLogSuite(t *testing.T, open func(t *testing.T) env) {
	ctx := t.Context()
	after := func(t *testing.T, l *writsql.ChangeLog, principal string, seq int64, limit int) []writsql.Change {
		t.Helper()
		changes, err := l.After(ctx, principal, seq, limit)
		if err != nil {
			t.Fatal(err)
		}
		return changes
	}
	ok := func(t *testing.T, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	t.Run("LatestChangeOfEachThing", func(t *testing.T) {
		l := changeLog(t, open(t), writsql.ChangeLogConfig{Name: "shop"})
		ok(t, l.Record(ctx, "order", "o-1", nil, []string{"ada", "bob", "ada", ""}))
		ok(t, l.Record(ctx, "order", "o-2", nil, []string{"ada"}))
		first := after(t, l, "ada", 0, 10)
		if got := show(t, first); got != "ada:order/o-1 ada:order/o-2" {
			t.Fatal(got)
		}
		if page := after(t, l, "ada", 0, 1); !reflect.DeepEqual(page, first[:1]) {
			t.Fatal(page)
		}
		cursor := first[1].Seq
		if left := after(t, l, "ada", cursor, 10); len(left) != 0 {
			t.Fatal(left)
		}
		// bob loses sight of o-1, and carol sees it.
		ok(t, l.Record(ctx, "order", "o-1", []string{"ada", "bob"}, []string{"ada", "carol"}))
		if got := show(t, after(t, l, "ada", cursor, 10)); got != "ada:order/o-1" {
			t.Fatal(got)
		}
		if got := show(t, after(t, l, "ada", 0, 10)); got != "ada:order/o-2 ada:order/o-1" {
			t.Fatal(got)
		}
		if got := show(t, after(t, l, "bob", 0, 10)) + show(t, after(t, l, "carol", 0, 10)); got != "-bob:order/o-1carol:order/o-1" {
			t.Fatal(got)
		}
		ok(t, l.Record(ctx, "order", "o-1", []string{"carol"}, nil))
		if got := show(t, after(t, l, "carol", 0, 10)); got != "-carol:order/o-1" {
			t.Fatal(got)
		}
		// Nothing for nobody.
		ok(t, l.Record(ctx, "order", "o-3", nil, []string{""}))
		ok(t, l.RecordAll(ctx, nil))
	})

	t.Run("RecordAll", func(t *testing.T) {
		l := changeLog(t, open(t), writsql.ChangeLogConfig{Name: "shop"})
		quoted := `o'"1\` + "\n"
		ok(t, l.RecordAll(ctx, []writsql.Change{
			{Principal: "ada", Kind: "order", ID: quoted, Seq: 99},
			{Principal: "ada", Kind: "invoice", ID: "i-1"},
			{Principal: "ada", Kind: "order", ID: "o-2"},
			{Principal: "ada", Kind: "order", ID: "o-2", Removed: true},
		}))
		changes := after(t, l, "ada", 0, 10)
		if got := show(t, changes); got != "ada:order/"+quoted+" ada:invoice/i-1 -ada:order/o-2" {
			t.Fatal(got)
		}
		if err := l.Record(ctx, "order", "\xff", nil, []string{"ada"}); err == nil {
			t.Error("recorded an ID that is not text")
		}
	})

	t.Run("RollsBackWithItsTransaction", func(t *testing.T) {
		e := open(t)
		l := changeLog(t, e, writsql.ChangeLogConfig{Name: "shop"})
		failed := errors.New("failed")
		err := e.db.Tx(ctx, func(ctx context.Context) error {
			if err := l.Lock(ctx); err != nil {
				return err
			}
			if err := l.Record(ctx, "order", "o-1", nil, []string{"ada"}); err != nil {
				return err
			}
			return failed
		})
		if !errors.Is(err, failed) || len(after(t, l, "ada", 0, 10)) != 0 {
			t.Fatal(err)
		}
		if err := l.Lock(ctx); err == nil {
			t.Error("locked without a transaction")
		}
	})

	t.Run("Follow", func(t *testing.T) {
		e := open(t)
		l := changeLog(t, e, writsql.ChangeLogConfig{Name: "shop"})
		var got []writsql.Change
		var sizes []int
		fail := error(nil)
		follow := func(want int) error {
			t.Helper()
			got, sizes = nil, nil
			n, err := l.Follow(ctx, "devices", 2, func(_ context.Context, changes []writsql.Change) error {
				got, sizes = append(got, changes...), append(sizes, len(changes))
				return fail
			})
			if n != want {
				t.Fatalf("followed %d changes, want %d", n, want)
			}
			return err
		}
		ok(t, l.Record(ctx, "order", "past", nil, []string{"ada"}))
		ok(t, follow(0)) // starts at the end
		ok(t, follow(0))
		for i := range 5 {
			ok(t, l.Record(ctx, "order", strconv.Itoa(i), nil, []string{"ada"}))
		}
		fail = errors.New("devices are unreachable")
		if err := follow(0); !errors.Is(err, fail) || len(got) != 2 {
			t.Fatal(got, err)
		}
		fail = nil
		ok(t, l.Record(ctx, "order", "0", []string{"ada"}, []string{"bob"}))
		ok(t, follow(6))
		if text := show(t, got); text != "ada:order/1 ada:order/2 ada:order/3 ada:order/4 -ada:order/0 bob:order/0" || !slices.Equal(sizes, []int{2, 2, 2}) {
			t.Fatal(text, sizes)
		}
		ok(t, follow(0))
	})

	// The layout that a service has already, in names of its own.
	t.Run("ExistingTables", func(t *testing.T) {
		e := open(t)
		cfg := writsql.ChangeLogConfig{Name: "shop_read.changes", Table: "changes", Sequence: "change_seq", Cursors: "push_cursor"}
		l := changeLog(t, e, cfg)
		ok(t, l.Record(ctx, "order", "o-1", nil, []string{"ada"}))
		var id string
		if err := e.db.Pool().QueryRowContext(ctx, "SELECT entity_id FROM changes").Scan(&id); err != nil || id != "o-1" {
			t.Fatal(id, err)
		}
		// A log that is only read can be a view.
		for _, stmt := range []string{"DROP VIEW IF EXISTS order_changes",
			"CREATE VIEW order_changes AS SELECT principal, 'orders' AS kind, '' AS entity_id, seq, removed FROM changes"} {
			if _, err := e.db.Pool().ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
		cfg.Table = "order_changes"
		view, err := writsql.NewChangeLog(e.db, cfg)
		ok(t, err)
		if got := show(t, after(t, view, "ada", 0, 1)); got != "ada:orders/" {
			t.Fatal(got)
		}
	})

	// Writers in transactions of different lengths, and a reader that goes on
	// after the last number it saw: it must see every thing.
	t.Run("ReaderSkipsNothing", func(t *testing.T) {
		e := open(t)
		l := changeLog(t, e, writsql.ChangeLogConfig{Name: "shop"})
		const writers, each = 8, 25
		var wg sync.WaitGroup
		var done atomic.Bool
		for w := range writers {
			wg.Go(func() {
				for i := range each {
					err := e.db.Tx(ctx, func(ctx context.Context) error {
						if err := l.Record(ctx, "order", fmt.Sprintf("%d-%d", w, i), nil, []string{"ada", "bob"}); err != nil {
							return err
						}
						time.Sleep(time.Duration((w*i)%3) * time.Millisecond)
						return nil
					})
					if err != nil {
						t.Error(err)
					}
				}
			})
		}
		go func() { wg.Wait(); done.Store(true) }()
		seen := map[string]bool{}
		for cursor, last := int64(0), false; ; {
			changes := after(t, l, "ada", cursor, 7)
			for _, c := range changes {
				seen[c.ID], cursor = true, c.Seq
			}
			if len(changes) == 0 {
				if last {
					break
				}
				last = done.Load()
			}
		}
		if len(seen) != writers*each {
			t.Fatalf("a reader saw %d of %d things", len(seen), writers*each)
		}
	})
}

func TestChangeLogConfig(t *testing.T) {
	e := openSQLite(t)
	mysql, _ := cask.New(e.db.Pool(), cask.Config{Dialect: cask.MySQL(func(error) cask.Class { return 0 })})
	for name, c := range map[string]struct {
		db  *cask.DB
		cfg writsql.ChangeLogConfig
	}{
		"no database":  {nil, writsql.ChangeLogConfig{Name: "shop"}},
		"no name":      {e.db, writsql.ChangeLogConfig{}},
		"bad table":    {e.db, writsql.ChangeLogConfig{Name: "shop", Table: "x; DROP"}},
		"long table":   {e.db, writsql.ChangeLogConfig{Name: "shop", Table: strings.Repeat("x", 51)}},
		"bad sequence": {e.db, writsql.ChangeLogConfig{Name: "shop", Sequence: "x'"}},
		"bad cursors":  {e.db, writsql.ChangeLogConfig{Name: "shop", Cursors: "a.b.c"}},
		"MySQL":        {mysql, writsql.ChangeLogConfig{Name: "shop"}},
	} {
		if _, err := writsql.NewChangeLog(c.db, c.cfg); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Indexes are made in the schema of their table.
	for _, tc := range []struct {
		dialect cask.Dialect
		want    string
	}{
		{cask.SQLite, "CREATE INDEX IF NOT EXISTS main.changes_by_seq ON changes (seq)"},
		{cask.Postgres, "CREATE INDEX IF NOT EXISTS changes_by_seq ON main.changes (seq)"},
	} {
		db, _ := cask.New(e.db.Pool(), cask.Config{Dialect: tc.dialect})
		l, err := writsql.NewChangeLog(db, writsql.ChangeLogConfig{Name: "shop", Table: "main.changes"})
		if err != nil {
			t.Fatal(err)
		}
		if ddl := l.Schema(); !slices.Contains(ddl, tc.want) {
			t.Errorf("%s: %q", tc.dialect.Name(), ddl)
		}
	}
	l := changeLog(t, e, writsql.ChangeLogConfig{Name: "shop", Table: "main.changes"})
	if err := l.Record(t.Context(), "order", "o-1", nil, []string{"ada"}); err != nil {
		t.Fatal(err)
	}
}

func TestChangeLogErrors(t *testing.T) {
	ctx := t.Context()
	e := openSQLite(t)
	l, err := writsql.NewChangeLog(e.db, writsql.ChangeLogConfig{Name: "shop"})
	if err != nil {
		t.Fatal(err)
	}
	nothing := func(context.Context, []writsql.Change) error { return nil }
	calls := map[string]func() error{
		"record": func() error { return l.Record(ctx, "order", "o-1", nil, []string{"ada"}) },
		"after":  func() error { _, err := l.After(ctx, "ada", 0, 1); return err },
		"follow": func() error { _, err := l.Follow(ctx, "devices", 1, nothing); return err },
	}
	for name, call := range calls {
		if call() == nil {
			t.Errorf("%s: no error without the tables", name)
		}
	}
	if err := l.CreateTables(ctx); err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func() error{
		"no limit":    func() error { _, err := l.After(ctx, "ada", 0, 0); return err },
		"no batch":    func() error { _, err := l.Follow(ctx, "devices", 0, nothing); return err },
		"no name":     func() error { _, err := l.Follow(ctx, "", 1, nothing); return err },
		"no function": func() error { _, err := l.Follow(ctx, "devices", 1, nil); return err },
	} {
		if call() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := calls["follow"](); err != nil {
		t.Fatal(err)
	}
	if _, err := e.db.Pool().Exec("DROP TABLE writ_changes"); err != nil {
		t.Fatal(err)
	}
	if calls["follow"]() == nil {
		t.Error("followed a log without its table")
	}
	_ = e.db.Pool().Close()
	if l.CreateTables(ctx) == nil {
		t.Error("created tables on a closed pool")
	}
}
