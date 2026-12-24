//go:build integration

package writsql_test

import (
	"context"
	"database/sql"
	"os"
	"strconv"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/cask"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ/writsql"
)

func openPostgres(t *testing.T) env {
	t.Helper()
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set POSTGRES_DSN or run make integration")
	}
	pool, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	return setup(t, pool, cask.Postgres, outbox.Postgres, func(n int) string { return "$" + strconv.Itoa(n) })
}

func TestIntegrationPostgres(t *testing.T) { suite(t, openPostgres) }

// While one replica follows the log, the others skip it.
func TestIntegrationPostgresFollowOnce(t *testing.T) {
	l := changeLog(t, openPostgres(t), writsql.ChangeLogConfig{Name: "shop"})
	follow := func(fn func([]writsql.Change)) int {
		n, err := l.Follow(t.Context(), "devices", 10, func(_ context.Context, changes []writsql.Change) error { fn(changes); return nil })
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	follow(func([]writsql.Change) { t.Error("gave changes of the past") })
	if err := l.Record(t.Context(), "order", "o-1", nil, []string{"ada", "bob"}); err != nil {
		t.Fatal(err)
	}
	n := follow(func(changes []writsql.Change) {
		if n := follow(func([]writsql.Change) { t.Error("gave the changes twice") }); n != 0 || len(changes) != 2 {
			t.Error(n, changes)
		}
	})
	if n != 2 {
		t.Fatal(n)
	}
}

// BenchmarkIntegrationRecord numbers a change of a thing that 1 and 100
// people see.
func BenchmarkIntegrationRecord(b *testing.B) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		b.Skip("set POSTGRES_DSN")
	}
	pool, err := sql.Open("pgx", dsn)
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	db, err := cask.New(pool, cask.Config{Dialect: cask.Postgres})
	if err != nil {
		b.Fatal(err)
	}
	l, err := writsql.NewChangeLog(db, writsql.ChangeLogConfig{Name: "bench"})
	if err != nil {
		b.Fatal(err)
	}
	if err := l.CreateTables(b.Context()); err != nil {
		b.Fatal(err)
	}
	for _, n := range []int{1, 100} {
		people := make([]string, n)
		for i := range people {
			people[i] = "user-" + strconv.Itoa(i)
		}
		b.Run("Principals="+strconv.Itoa(n), func(b *testing.B) {
			for b.Loop() {
				if err := l.Record(b.Context(), "order", "o-1", nil, people); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
