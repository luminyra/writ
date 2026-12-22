package writsql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/cask"
	"github.com/luminyra/dove"
	"github.com/luminyra/dove/outbox"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writsql"
)

// env is a database with an outbox, an orders table and its read model.
type env struct {
	db         *cask.DB
	box        *outbox.Outbox
	boxDialect outbox.Dialect
	// ph returns the placeholder of the n-th argument.
	ph func(n int) string
}

func (e env) q(query string) string {
	n := 0
	var b strings.Builder
	for _, r := range query {
		if r == '?' {
			n++
			b.WriteString(e.ph(n))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func setup(t *testing.T, pool *sql.DB, dialect cask.Dialect, boxDialect outbox.Dialect, ph func(int) string) env {
	t.Helper()
	db, err := cask.New(pool, cask.Config{Dialect: dialect})
	if err != nil {
		t.Fatal(err)
	}
	box, err := outbox.New(pool, outbox.Config{Dialect: boxDialect})
	if err != nil {
		t.Fatal(err)
	}
	e := env{db: db, box: box, boxDialect: boxDialect, ph: ph}
	stmts := append(box.Schema(),
		"DROP TABLE IF EXISTS orders",
		"CREATE TABLE orders (id VARCHAR(64) PRIMARY KEY, status VARCHAR(32) NOT NULL, version BIGINT NOT NULL)",
		"DROP TABLE IF EXISTS order_summary",
		"CREATE TABLE order_summary (id VARCHAR(64) PRIMARY KEY, status VARCHAR(32) NOT NULL, applied INTEGER NOT NULL)",
		"DROP TABLE IF EXISTS writ_projection",
		"DELETE FROM dove_outbox",
		"DELETE FROM dove_outbox_dedup",
	)
	for _, stmt := range stmts {
		if _, err := pool.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
	return e
}

// Order is the aggregate of the suite.
type Order struct {
	writ.Root
	Status string
}

type StatusChanged struct {
	writ.EventMeta
	Status string `json:"status"`
}

func (o *Order) set(status string) {
	o.Status = status
	o.Record(&StatusChanged{Name: "order." + status, Status: status})
}

// orders is a SQL repository with optimistic concurrency.
type orders struct{ env }

func (r orders) Load(ctx context.Context, id string) (*Order, error) {
	var o Order
	var version int64
	err := r.db.Conn(ctx).QueryRowContext(ctx, r.q("SELECT status, version FROM orders WHERE id = ?"), id).Scan(&o.Status, &version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, writ.NotFound("order", id)
	}
	o.Root = writ.LoadRoot(id, version)
	return &o, err
}

func (r orders) Save(ctx context.Context, o *Order) error {
	conn := r.db.Conn(ctx)
	if o.Version() == 0 {
		if _, err := conn.ExecContext(ctx, r.q("INSERT INTO orders (id, status, version) VALUES (?, ?, 1)"), o.ID(), o.Status); err != nil {
			return err
		}
	} else {
		res, err := conn.ExecContext(ctx, r.q("UPDATE orders SET status = ?, version = ? WHERE id = ? AND version = ?"), o.Status, o.Next(), o.ID(), o.Version())
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return writ.Conflict("order", o.ID(), o.Version())
		}
	}
	writ.Track(ctx, o)
	return nil
}

// mapper publishes every status change on the orders topic, except the
// internal "noted" status.
func mapper(_ context.Context, e writ.Event) ([]dove.Message, error) {
	sc, ok := e.(*StatusChanged)
	if !ok || sc.Status == "noted" {
		return nil, nil
	}
	body, err := json.Marshal(sc)
	return []dove.Message{{Topic: "orders", Payload: body, Headers: map[string]string{"x-extra": "1"}}}, err
}

type setStatus struct{ ID, Status string }

// command builds the use case under test: create the order when it does
// not exist, then set its status.
func command(e env, m writsql.Mapper) writ.Command[setStatus, int64] {
	return commandWith(e, writsql.Commit(e.db, e.box, m))
}

// commandWith builds the use case with commit as its event layer.
func commandWith(e env, commit writ.Layer) writ.Command[setStatus, int64] {
	repo := orders{e}
	h := writ.Func[setStatus, int64](func(ctx context.Context, c setStatus) (int64, error) {
		o, err := repo.Load(ctx, c.ID)
		if errors.Is(err, writ.ErrNotFound) {
			o, err = &Order{Root: writ.NewRoot(c.ID)}, nil
		}
		if err != nil {
			return 0, err
		}
		if c.Status == "fail" {
			o.set("failing")
			if err := repo.Save(ctx, o); err != nil {
				return 0, err
			}
			return 0, errors.New("failed after saving")
		}
		o.set(c.Status)
		if err := repo.Save(ctx, o); err != nil {
			return 0, err
		}
		return o.Version(), nil
	})
	return writ.NewCommand("orders.SetStatus", h, commit)
}

// capture is a publisher that the relay forwards to.
type capture struct {
	mu   sync.Mutex
	msgs []dove.Message
	got  chan struct{}
}

func (c *capture) Publish(_ context.Context, msgs ...dove.Message) error {
	c.mu.Lock()
	c.msgs = append(c.msgs, msgs...)
	c.mu.Unlock()
	select {
	case c.got <- struct{}{}:
	default:
	}
	return nil
}

func (c *capture) wait(t *testing.T, n int) []dove.Message {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		c.mu.Lock()
		if len(c.msgs) >= n {
			msgs := append([]dove.Message(nil), c.msgs...)
			c.mu.Unlock()
			return msgs
		}
		c.mu.Unlock()
		select {
		case <-c.got:
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatalf("relayed %d messages, want %d", len(c.msgs), n)
		}
	}
}

func relay(t *testing.T, e env) *capture {
	t.Helper()
	c := &capture{got: make(chan struct{}, 1)}
	r := e.box.Relay(c, outbox.RelayConfig{Interval: time.Hour})
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return c
}

// staged counts the messages in the outbox table.
func staged(t *testing.T, e env) int {
	t.Helper()
	var n int
	if err := e.db.Pool().QueryRowContext(t.Context(), "SELECT COUNT(*) FROM dove_outbox").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// suite runs the tests that hold on every supported database.
func suite(t *testing.T, open func(t *testing.T) env) {
	t.Run("CommitStagesEventsWithTheChange", func(t *testing.T) {
		e := open(t)
		sent := relay(t, e)
		place := command(e, mapper)
		if v, err := place.Handle(t.Context(), setStatus{"o-1", "placed"}); err != nil || v != 1 {
			t.Fatal(v, err)
		}
		if v, err := place.Handle(t.Context(), setStatus{"o-1", "paid"}); err != nil || v != 2 {
			t.Fatal(v, err)
		}
		msgs := sent.wait(t, 2) // woken after commit: the relay polls hourly
		for i, want := range []struct {
			event, version string
		}{{"order.placed", "1"}, {"order.paid", "2"}} {
			m := msgs[i]
			if m.Topic != "orders" || m.Key != "o-1" || m.ID == "" || m.Time.IsZero() ||
				m.Headers[writsql.HeaderEvent] != want.event || m.Headers[writsql.HeaderAggregate] != "o-1" ||
				m.Headers[writsql.HeaderVersion] != want.version || m.Headers["x-extra"] != "1" {
				t.Errorf("message %d: %+v", i, m)
			}
		}
	})

	t.Run("CommitToRunsEverySink", func(t *testing.T) {
		e := open(t)
		work, err := outbox.New(e.db.Pool(), outbox.Config{Table: "writ_work", Dialect: e.boxDialect})
		if err != nil {
			t.Fatal(err)
		}
		for _, stmt := range append(work.Schema(), "DELETE FROM writ_work") {
			if _, err := e.db.Pool().ExecContext(t.Context(), stmt); err != nil {
				t.Fatal(stmt, err)
			}
		}
		var seen []string
		audit := func(ctx context.Context, events []writ.Event) error {
			for _, ev := range events {
				seen = append(seen, ev.EventName())
			}
			if len(events) > 0 && events[0].EventName() == "order.refused" {
				return errors.New("audit refused")
			}
			return nil
		}
		cmd := commandWith(e, writsql.CommitTo(e.db,
			writsql.Outbox(e.db, e.box, mapper),
			writsql.Outbox(e.db, work, mapper, writsql.WithoutHeaders()),
			audit))
		if _, err := cmd.Handle(t.Context(), setStatus{"o-1", "placed"}); err != nil {
			t.Fatal(err)
		}
		if n := staged(t, e); n != 1 {
			t.Fatalf("staged %d in the first outbox, want 1", n)
		}
		got := relay(t, env{db: e.db, box: work}).wait(t, 1)[0]
		if _, ok := got.Headers[writsql.HeaderEvent]; ok || got.Headers["x-extra"] != "1" || got.Key != "o-1" {
			t.Errorf("work message without writ-* headers: %+v", got)
		}
		// A sink's error rolls back the change and every outbox.
		if _, err := cmd.Handle(t.Context(), setStatus{"o-1", "refused"}); err == nil {
			t.Fatal("a failing sink committed")
		}
		if n := staged(t, e); n != 1 {
			t.Fatalf("staged %d after a rollback, want 1", n)
		}
		if o, err := (orders{e}).Load(t.Context(), "o-1"); err != nil || o.Status != "placed" {
			t.Fatalf("order after a rollback: %+v %v", o, err)
		}
		if strings.Join(seen, ",") != "order.placed,order.refused" {
			t.Errorf("audit saw %v", seen)
		}
	})

	t.Run("MapperReadsInTheTransaction", func(t *testing.T) {
		e := open(t)
		var status string
		reading := func(ctx context.Context, ev writ.Event) ([]dove.Message, error) {
			// The order is not committed yet: only the command's
			// transaction, which ctx carries, sees it.
			err := e.db.Conn(ctx).QueryRowContext(ctx, e.q("SELECT status FROM orders WHERE id = ?"), ev.AggregateID()).Scan(&status)
			return nil, err
		}
		if _, err := command(e, reading).Handle(t.Context(), setStatus{"o-1", "placed"}); err != nil {
			t.Fatal(err)
		}
		if status != "placed" {
			t.Errorf("mapper read %q", status)
		}
	})

	t.Run("RelayAfterRestart", func(t *testing.T) {
		// The program "crashes" after the commit: nothing publishes, and a
		// relay started later finds the message in the table.
		e := open(t)
		if _, err := command(e, mapper).Handle(t.Context(), setStatus{"o-1", "placed"}); err != nil {
			t.Fatal(err)
		}
		if n := staged(t, e); n != 1 {
			t.Fatalf("staged %d", n)
		}
		if msgs := relay(t, e).wait(t, 1); msgs[0].Headers[writsql.HeaderEvent] != "order.placed" {
			t.Fatalf("%+v", msgs[0])
		}
	})

	t.Run("ConcurrentDeliveries", func(t *testing.T) {
		e := open(t)
		var mu sync.Mutex
		count := 0
		p := projection(t, e, func(context.Context, dove.Message) error {
			mu.Lock()
			count++
			mu.Unlock()
			return nil
		})
		const n = 8
		var wg sync.WaitGroup
		errs := make(chan error, 2*n)
		for v := range int64(n) {
			msg := dove.Message{ID: "m" + strconv.FormatInt(v, 10), Topic: "orders",
				Headers: map[string]string{writsql.HeaderAggregate: "o-1", writsql.HeaderVersion: strconv.FormatInt(v+1, 10)}}
			for range 2 { // each message twice, at the same time
				wg.Go(func() {
					if err := p.Handler()(t.Context(), msg); err != nil && !errors.Is(err, dove.ErrInFlight) {
						errs <- err
					}
				})
			}
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Error(err)
		}
		if v, _ := p.Version(t.Context(), "o-1"); v != n {
			t.Errorf("position %d, want %d", v, n)
		}
		if count > n {
			t.Errorf("applied %d messages, at most %d", count, n)
		}
	})

	t.Run("RollbackDiscardsEvents", func(t *testing.T) {
		e := open(t)
		place := command(e, mapper)
		if _, err := place.Handle(t.Context(), setStatus{"o-1", "fail"}); err == nil {
			t.Fatal("no error")
		}
		if n := staged(t, e); n != 0 {
			t.Fatalf("staged %d messages of a failed command", n)
		}
		if _, err := (orders{e}).Load(t.Context(), "o-1"); !errors.Is(err, writ.ErrNotFound) {
			t.Fatal("the order was saved", err)
		}
		// Internal events stage nothing, and a mapper error rolls back.
		if _, err := place.Handle(t.Context(), setStatus{"o-1", "noted"}); err != nil || staged(t, e) != 0 {
			t.Fatal(err)
		}
		broken := command(e, func(context.Context, writ.Event) ([]dove.Message, error) { return nil, errors.New("cannot map") })
		if _, err := broken.Handle(t.Context(), setStatus{"o-2", "placed"}); err == nil || err.Error() != "cannot map" {
			t.Fatal(err)
		}
		untitled := command(e, func(context.Context, writ.Event) ([]dove.Message, error) { return []dove.Message{{}}, nil })
		if _, err := untitled.Handle(t.Context(), setStatus{"o-2", "placed"}); err == nil || !strings.Contains(err.Error(), "no topic") {
			t.Fatal(err)
		}
		if _, err := (orders{e}).Load(t.Context(), "o-2"); !errors.Is(err, writ.ErrNotFound) {
			t.Fatal("the order was saved", err)
		}
	})

	t.Run("CommitJoinsOuterTransaction", func(t *testing.T) {
		e := open(t)
		place := command(e, mapper)
		outer := errors.New("outer rolls back")
		err := e.db.Tx(t.Context(), func(ctx context.Context) error {
			if _, err := place.Handle(ctx, setStatus{"o-1", "placed"}); err != nil {
				return err
			}
			return outer
		})
		if !errors.Is(err, outer) || staged(t, e) != 0 {
			t.Fatal(err, staged(t, e))
		}
	})

	t.Run("ConcurrentCommandsConflict", func(t *testing.T) {
		e := open(t)
		repo := orders{e}
		if _, err := command(e, mapper).Handle(t.Context(), setStatus{"o-1", "placed"}); err != nil {
			t.Fatal(err)
		}
		a, _ := repo.Load(t.Context(), "o-1")
		b, _ := repo.Load(t.Context(), "o-1")
		a.set("paid")
		b.set("canceled")
		if err := repo.Save(t.Context(), a); err != nil {
			t.Fatal(err)
		}
		if err := repo.Save(t.Context(), b); !errors.Is(err, writ.ErrConflict) {
			t.Fatal(err)
		}
	})

	t.Run("ProjectionAppliesOnceInOrder", func(t *testing.T) {
		e := open(t)
		var applied []string
		p := projection(t, e, func(ctx context.Context, msg dove.Message) error {
			var sc StatusChanged
			if err := json.Unmarshal(msg.Payload, &sc); err != nil {
				return dove.Permanent(err)
			}
			if sc.Status == "explode" {
				return errors.New("read model unavailable")
			}
			applied = append(applied, sc.Status)
			_, err := e.db.Conn(ctx).ExecContext(ctx, e.q("INSERT INTO order_summary (id, status, applied) VALUES (?, ?, 1) "+
				"ON CONFLICT (id) DO UPDATE SET status = excluded.status, applied = order_summary.applied + 1"), sc.Aggregate, sc.Status)
			return err
		})
		sent := relay(t, e)
		place := command(e, mapper)
		for _, s := range []string{"placed", "paid"} {
			if _, err := place.Handle(t.Context(), setStatus{"o-1", s}); err != nil {
				t.Fatal(err)
			}
		}
		msgs := sent.wait(t, 2)
		h := p.Handler()
		for _, m := range []dove.Message{msgs[0], msgs[1], msgs[1], msgs[0]} { // redelivered, then a stale one
			if err := h(t.Context(), m); err != nil {
				t.Fatal(err)
			}
		}
		stale := msgs[0]
		stale.ID = "another-id-of-version-1"
		if err := h(t.Context(), stale); err != nil {
			t.Fatal(err)
		}
		if strings.Join(applied, ",") != "placed,paid" {
			t.Fatalf("applied %v", applied)
		}
		if v, err := p.Version(t.Context(), "o-1"); v != 2 || err != nil {
			t.Fatal(v, err)
		}
		if v, err := p.Version(t.Context(), "o-unknown"); v != 0 || err != nil {
			t.Fatal(v, err)
		}

		// A failed apply rolls back the position and lets the message be redelivered.
		boom := msgs[1]
		boom.ID, boom.Headers = "boom", map[string]string{writsql.HeaderAggregate: "o-1", writsql.HeaderVersion: "3"}
		boom.Payload, _ = json.Marshal(StatusChanged{Aggregate: "o-1", Status: "explode"})
		if err := h(t.Context(), boom); err == nil {
			t.Fatal("no error")
		}
		if v, _ := p.Version(t.Context(), "o-1"); v != 2 {
			t.Fatal("advanced on failure", v)
		}
		// A message without writ headers is applied without a position.
		plain := dove.Message{ID: "plain", Topic: "orders"}
		plain.Payload, _ = json.Marshal(StatusChanged{Aggregate: "o-9", Status: "imported"})
		if err := h(t.Context(), plain); err != nil {
			t.Fatal(err)
		}
		bad := dove.Message{ID: "bad", Topic: "orders", Headers: map[string]string{writsql.HeaderVersion: "x"}}
		if err := h(t.Context(), bad); err == nil || !strings.Contains(err.Error(), "invalid writ-version") {
			t.Fatal(err)
		}
	})

	t.Run("SeveralEventsOfOneVersion", func(t *testing.T) { severalEventsOfOneVersion(t, open) })

	t.Run("WaitForVersion", func(t *testing.T) {
		e := open(t)
		p := projection(t, e, func(context.Context, dove.Message) error { return nil })
		if err := p.Wait(t.Context(), "o-1", 0); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		err := p.Wait(ctx, "o-1", 1)
		if !errors.Is(err, writsql.ErrBehind) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if applied, _ := writsql.AppliedKey.From(err); applied != 0 {
			t.Fatal(applied)
		}
		// MaxWait running out is not the caller's deadline.
		short, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "orders.summary", Poll: 10 * time.Millisecond, MaxWait: 50 * time.Millisecond}, func(context.Context, dove.Message) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := short.Wait(t.Context(), "o-1", 1); !errors.Is(err, writsql.ErrBehind) || errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}

		done := make(chan error, 1)
		go func() { done <- p.Wait(t.Context(), "o-1", 2) }()
		for v := range int64(3) {
			msg := dove.Message{ID: "m" + strconv.FormatInt(v, 10), Topic: "orders",
				Headers: map[string]string{writsql.HeaderAggregate: "o-1", writsql.HeaderVersion: strconv.FormatInt(v+1, 10)}}
			if err := p.Handler()(t.Context(), msg); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Wait did not return")
		}
	})
}

func projection(t *testing.T, e env, apply writsql.Apply) *writsql.Projection {
	t.Helper()
	p, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{Name: "orders.summary", Poll: 10 * time.Millisecond}, apply)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range p.Schema() {
		if _, err := e.db.Pool().ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(stmt, err)
		}
	}
	return p
}

// paySplit records several events in one version, each on a topic of its
// own but the last two.
func paySplit(e env) writ.Command[string, int64] {
	topics := map[string]string{"order.placed": "shop.orders.placed", "order.paid": "shop.orders.paid", "order.shipped": "shop.orders.paid"}
	m := func(_ context.Context, ev writ.Event) ([]dove.Message, error) {
		return []dove.Message{{Topic: topics[ev.EventName()]}}, nil
	}
	return writ.NewCommand("orders.PaySplit", writ.Func[string, int64](func(ctx context.Context, id string) (int64, error) {
		// Another aggregate in between has a version of its own.
		o, other := &Order{Root: writ.NewRoot(id)}, &Order{Root: writ.NewRoot(id + "-gift")}
		o.set("placed")
		o.set("paid")
		o.set("shipped")
		other.set("placed")
		if err := (orders{e}).Save(ctx, o); err != nil {
			return 0, err
		}
		return o.Version(), (orders{e}).Save(ctx, other)
	}), writsql.Commit(e.db, e.box, m))
}

func severalEventsOfOneVersion(t *testing.T, open func(t *testing.T) env) {
	e := open(t)
	version, err := paySplit(e).Handle(t.Context(), "o-1")
	if err != nil {
		t.Fatal(err)
	}
	msgs := relay(t, e).wait(t, 4)
	var pending []string
	for _, m := range msgs {
		pending = append(pending, m.Headers[writsql.HeaderPending])
	}
	if got := strings.Join(pending, ","); got != "shop.orders.paid,shop.orders.paid,," {
		t.Fatalf("pending headers %q", got)
	}

	// steps says, for a subscription, the position after each message of
	// o-1 that it receives.
	for _, tc := range []struct {
		subscription string
		steps        []int64
	}{
		{"", []int64{0, 0, 1}}, // the handler alone
		{"shop.orders.placed", []int64{1}},
		{"shop.orders.paid", []int64{-1, 0, 1}},
		{"shop.*.*", []int64{0, 0, 1}},
		{"shop.>", []int64{0, 0, 1}},
		{"shop.orders", []int64{1, 1, 1}},
		{"shop.orders.placed.eu", []int64{1, 1, 1}},
	} {
		t.Run("Subscription="+tc.subscription, func(t *testing.T) {
			p, err := writsql.NewProjection(e.db, e.box, writsql.ProjectionConfig{
				Name: "pending." + tc.subscription, Poll: time.Millisecond, MaxWait: 20 * time.Millisecond,
			}, func(context.Context, dove.Message) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			for _, stmt := range p.Schema() {
				if _, err := e.db.Pool().ExecContext(t.Context(), stmt); err != nil {
					t.Fatal(err)
				}
			}
			for i, want := range tc.steps {
				if want < 0 {
					continue // on a topic that it does not receive
				}
				deliver(t, p, tc.subscription, msgs[i])
				if v, err := p.Version(t.Context(), "o-1"); err != nil || v != want {
					t.Fatalf("after message %d: position %d, %v; want %d", i, v, err, want)
				}
				if err := p.Wait(t.Context(), "o-1", version); (err == nil) != (want == version) {
					t.Fatalf("after message %d: Wait = %v", i, err)
				}
			}
			// A version staged before the header existed, and one whose
			// predecessor never completed, still advance.
			for v := range int64(2) {
				old := dove.Message{ID: "old-" + strconv.FormatInt(v, 10), Topic: "shop.orders.placed",
					Headers: map[string]string{writsql.HeaderAggregate: "o-1", writsql.HeaderVersion: strconv.FormatInt(v+2, 10)}}
				if v == 0 {
					old.Headers[writsql.HeaderPending] = "shop.orders.placed shop.orders.paid"
				}
				deliver(t, p, tc.subscription, old)
			}
			if v, err := p.Version(t.Context(), "o-1"); err != nil || v != 3 {
				t.Fatal(v, err)
			}
		})
	}
}

// deliver runs msg through a dove.Consumer subscribed to subscription, or
// through the handler itself when that is empty.
func deliver(t *testing.T, p *writsql.Projection, subscription string, msg dove.Message) {
	t.Helper()
	if subscription == "" {
		if err := p.Handler()(t.Context(), msg); err != nil {
			t.Fatal(err)
		}
		return
	}
	src := &oneSource{topic: subscription, msg: msg, settled: make(chan error, 1)}
	c := dove.NewConsumer(src, p.Handler(), dove.ConsumerConfig{})
	if err := c.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-src.settled; err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
}

// oneSource is a subscription to topic that delivers msg once.
type oneSource struct {
	topic   string
	msg     dove.Message
	sent    atomic.Bool
	settled chan error
}

func (s *oneSource) Fetch(ctx context.Context, _ int) ([]dove.Delivery, error) {
	if !s.sent.Swap(true) {
		return []dove.Delivery{oneDelivery{s}}, nil
	}
	<-ctx.Done()
	return nil, io.ErrClosedPipe
}
func (s *oneSource) Describe() dove.SourceInfo { return dove.SourceInfo{Topic: s.topic} }
func (*oneSource) As(any) bool                 { return false }
func (*oneSource) Close() error                { return nil }

type oneDelivery struct{ s *oneSource }

func (d oneDelivery) Message() dove.Message     { return d.s.msg }
func (oneDelivery) Attempt() int                { return 1 }
func (d oneDelivery) Ack(context.Context) error { d.s.settled <- nil; return nil }
func (d oneDelivery) Nack(context.Context, time.Duration) error {
	d.s.settled <- errors.New("not acknowledged")
	return nil
}
func (oneDelivery) As(any) bool { return false }
