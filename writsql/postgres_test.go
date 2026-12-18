//go:build integration

package writsql_test

import (
	"database/sql"
	"os"
	"strconv"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/luminyra/cask"
	"github.com/luminyra/dove/outbox"
)

func TestIntegrationPostgres(t *testing.T) {
	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		t.Skip("set POSTGRES_DSN or run make integration")
	}
	suite(t, func(t *testing.T) env {
		pool, err := sql.Open("pgx", dsn)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { pool.Close() })
		return setup(t, pool, cask.Postgres, outbox.Postgres, func(n int) string { return "$" + strconv.Itoa(n) })
	})
}
