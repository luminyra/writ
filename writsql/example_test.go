package writsql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writsql"
	_ "modernc.org/sqlite"
)

// Ticket is an aggregate.
type Ticket struct {
	writ.Root
	Title string
}

type TicketOpened struct {
	writ.EventMeta
	Title string `json:"title"`
}

func OpenTicket(id, title string) *Ticket {
	t := &Ticket{Root: writ.NewRoot(id), Title: title}
	t.Record(&TicketOpened{Name: "ticket.opened", Title: title})
	return t
}

// Tickets is its repository. It writes in the transaction of the context
// and calls writ.Track after each save.
type Tickets struct{ db *cask.DB }

func (r Tickets) Save(ctx context.Context, t *Ticket) error {
	_, err := r.db.Conn(ctx).ExecContext(ctx, "INSERT INTO tickets (id, title, version) VALUES (?, ?, ?)", t.ID(), t.Title, t.Next())
	if err == nil {
		writ.Track(ctx, t)
	}
	return err
}

type Open struct{ ID, Title string }

// A command saves a ticket and stages its event in the same transaction; a
// projection applies the relayed message once, and a query waits for the
// version the command returned.
func Example() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "writ")
	defer os.RemoveAll(dir)
	pool, _ := sql.Open("sqlite", filepath.Join(dir, "desk.db"))
	defer pool.Close()
	pool.SetMaxOpenConns(1)

	db, _ := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	box, _ := outbox.New(pool, outbox.Config{Dialect: outbox.SQLite})

	// The domain event becomes an integration message.
	toMessages := func(_ context.Context, e writ.Event) ([]dove.Message, error) {
		body, err := json.Marshal(e)
		return []dove.Message{{Topic: "desk.tickets", Payload: body}}, err
	}
	tickets := Tickets{db}
	open := writ.NewCommand("desk.OpenTicket",
		writ.Func[Open, int64](func(ctx context.Context, c Open) (int64, error) {
			t := OpenTicket(c.ID, c.Title)
			if err := tickets.Save(ctx, t); err != nil {
				return 0, err
			}
			return t.Version(), nil
		}),
		writsql.Commit(db, box, toMessages))

	// The read model.
	board, _ := writsql.NewProjection(db, box, writsql.ProjectionConfig{Name: "desk.board"},
		func(ctx context.Context, msg dove.Message) error {
			var e TicketOpened
			if err := json.Unmarshal(msg.Payload, &e); err != nil {
				return dove.Permanent(err)
			}
			_, err := db.Conn(ctx).ExecContext(ctx, "INSERT INTO board (id, title) VALUES (?, ?)", e.Aggregate, e.Title)
			return err
		})

	for _, stmt := range append(append(box.Schema(), board.Schema()...),
		"CREATE TABLE tickets (id TEXT PRIMARY KEY, title TEXT NOT NULL, version INTEGER NOT NULL)",
		"CREATE TABLE board (id TEXT PRIMARY KEY, title TEXT NOT NULL)") {
		if _, err := pool.Exec(stmt); err != nil {
			panic(err)
		}
	}

	version, err := open.Handle(ctx, Open{ID: "t-1", Title: "Printer on fire"})
	fmt.Println("opened at version", version, err)

	// In production a relay forwards the outbox to a broker and a
	// dove.Consumer runs board.Handler(). Here the memory broker stands in.
	broker := dove.NewMemory()
	defer broker.Close()
	src, _ := broker.Subscribe("desk.tickets", "desk.board")
	relay := box.Relay(broker, outbox.RelayConfig{})
	_ = relay.Start(ctx)
	deliveries, _ := src.Fetch(ctx, 10)
	_ = relay.Close()
	for _, d := range deliveries {
		msg := d.Message()
		fmt.Println(msg.Topic, msg.Key, msg.Headers[writsql.HeaderEvent], msg.Headers[writsql.HeaderVersion])
		_ = board.Handler()(ctx, msg)
		_ = board.Handler()(ctx, msg) // a redelivery is not applied again
	}

	// The query reads its own write.
	if err := board.Wait(ctx, "t-1", version); err != nil {
		fmt.Println(err)
	}
	var n int
	_ = pool.QueryRow("SELECT COUNT(*) FROM board").Scan(&n)
	fmt.Println("board rows:", n)
	// Output:
	// opened at version 1 <nil>
	// desk.tickets t-1 ticket.opened 1
	// board rows: 1
}

// A projection records who sees each change of an order, and the client of a
// person asks for what came after the last change it has seen.
func ExampleChangeLog() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "writ")
	defer os.RemoveAll(dir)
	pool, _ := sql.Open("sqlite", filepath.Join(dir, "shop.db"))
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	db, _ := cask.New(pool, cask.Config{Dialect: cask.SQLite})

	log, err := writsql.NewChangeLog(db, writsql.ChangeLogConfig{Name: "shop.changes"})
	if err != nil {
		panic(err)
	}
	if err := log.CreateTables(ctx); err != nil { // or a migration with log.Schema()
		panic(err)
	}
	sync := func(user string, cursor int64) int64 {
		changes, err := log.After(ctx, user, cursor, 100)
		if err != nil {
			panic(err)
		}
		for _, c := range changes {
			if c.Removed {
				fmt.Println(user, "no longer sees", c.Kind, c.ID)
			} else {
				fmt.Println(user, "reads", c.Kind, c.ID) // as it is now
			}
			cursor = c.Seq
		}
		return cursor
	}

	// In a projection, ctx carries the transaction that updates the read model.
	_ = log.Record(ctx, "order", "o-1", nil, []string{"ada", "bob"})
	_ = log.Record(ctx, "order", "o-2", nil, []string{"ada"})
	ada, bob := sync("ada", 0), sync("bob", 0)

	// Order o-1 moves from bob to carol.
	_ = log.Record(ctx, "order", "o-1", []string{"ada", "bob"}, []string{"ada", "carol"})
	sync("ada", ada)
	sync("bob", bob)
	// Output:
	// ada reads order o-1
	// ada reads order o-2
	// bob reads order o-1
	// ada reads order o-1
	// bob no longer sees order o-1
}

// Tell the connected devices of people that they have something to sync, such
// as every second with tick, and once whatever the number of replicas.
func ExampleChangeLog_Follow() {
	ctx := context.Background()
	dir, _ := os.MkdirTemp("", "writ")
	defer os.RemoveAll(dir)
	pool, _ := sql.Open("sqlite", filepath.Join(dir, "shop.db"))
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	db, _ := cask.New(pool, cask.Config{Dialect: cask.SQLite})
	log, _ := writsql.NewChangeLog(db, writsql.ChangeLogConfig{Name: "shop.changes"})
	_ = log.CreateTables(ctx)

	tellDevices := func(ctx context.Context) error {
		_, err := log.Follow(ctx, "devices", 500, func(_ context.Context, changes []writsql.Change) error {
			var people []string
			for _, c := range changes {
				people = append(people, c.Principal)
			}
			slices.Sort(people)
			fmt.Println("push to", slices.Compact(people)) // devices.Push(...) of pier/sdk
			return nil
		})
		return err
	}
	_ = tellDevices(ctx) // the first call starts at the end of the log
	_ = log.Record(ctx, "order", "o-1", nil, []string{"ada", "bob"})
	_ = log.Record(ctx, "order", "o-2", nil, []string{"ada"})
	_ = tellDevices(ctx)
	_ = tellDevices(ctx)
	// Output: push to [ada bob]
}
