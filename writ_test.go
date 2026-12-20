package writ_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writtest"
)

type fieldError struct{}

func (fieldError) Error() string { return "name is required" }
func (fieldError) Field() string { return "name" }

func echo() writ.Func[string, string] {
	return func(_ context.Context, s string) (string, error) { return s, nil }
}

func TestChainPanics(t *testing.T) {
	for name, build := range map[string]func(){
		"no operation": func() { writ.NewCommand("", echo()) },
		"no handler":   func() { writ.NewQuery[string, string]("q", nil) },
		"wrong types": func() {
			writ.NewQuery("q", echo(),
				writ.Decorator[int, string](func(_ writ.Info, next writ.Handler[int, string]) writ.Handler[int, string] { return next }))
		},
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatal("did not panic")
				}
				if name == "wrong types" && !strings.Contains(fmt.Sprint(r), "writ.Decorator[string, string]") {
					t.Errorf("panic %v", r)
				}
			}()
			build()
		})
	}
}

func TestChainSkipsNil(t *testing.T) {
	var mw writ.Middleware
	var dec writ.Decorator[string, string]
	h := writ.NewCommand("c", echo(), nil, mw, dec)
	if out, err := h.Handle(t.Context(), "x"); out != "x" || err != nil {
		t.Fatal(out, err)
	}
}

func TestMiddlewareError(t *testing.T) {
	refuse := writ.Middleware(func(context.Context, writ.Call, func(context.Context) error) error {
		return errors.New("no")
	})
	if out, err := writ.NewQuery("q", echo(), refuse).Handle(t.Context(), "x"); out != "" || err == nil {
		t.Fatal(out, err)
	}
	failing := writ.Func[string, string](func(context.Context, string) (string, error) { return "partial", errors.New("failed") })
	pass := writ.Middleware(func(ctx context.Context, _ writ.Call, next func(context.Context) error) error { return next(ctx) })
	if out, err := writ.NewQuery("q", failing, pass).Handle(t.Context(), "x"); out != "partial" || err == nil {
		t.Fatal("a handler's error passed through keeps its result", out, err)
	}
	wrap := writ.Middleware(func(ctx context.Context, _ writ.Call, next func(context.Context) error) error {
		if err := next(ctx); err != nil {
			return fmt.Errorf("tx: %w", err)
		}
		return nil
	})
	if out, err := writ.NewQuery("q", failing, wrap, pass).Handle(t.Context(), "x"); out != "partial" || err == nil {
		t.Fatal("a wrapped handler's error keeps its result", out, err)
	}
	other := writ.Middleware(func(ctx context.Context, _ writ.Call, next func(context.Context) error) error {
		_ = next(ctx)
		return errors.New("commit failed")
	})
	if out, err := writ.NewQuery("q", failing, other).Handle(t.Context(), "x"); out != "" || err == nil {
		t.Fatal("a middleware's own error returns the zero result", out, err)
	}
	ok := writ.Func[string, string](func(context.Context, string) (string, error) { return "done", nil })
	if out, err := writ.NewQuery("q", ok, other).Handle(t.Context(), "x"); out != "" || err == nil {
		t.Fatal("a middleware failing after success returns the zero result", out, err)
	}
}

func TestErrors(t *testing.T) {
	for _, c := range []struct {
		err    error
		code   string
		status int
	}{
		{writ.NotFound("order", "o-1"), "WRIT_NOT_FOUND", http.StatusNotFound},
		{writ.Conflict("order", "o-1", 3), "WRIT_CONFLICT", http.StatusConflict},
		{writ.ErrUnauthenticated, "WRIT_UNAUTHENTICATED", http.StatusUnauthorized},
		{writ.ErrForbidden, "WRIT_FORBIDDEN", http.StatusForbidden},
	} {
		if code, _ := errs.Code.From(c.err); code != c.code {
			t.Errorf("%v: code %q", c.err, code)
		}
		e, ok := errors.AsType[interface {
			error
			HTTPStatus() int
		}](c.err)
		if !ok || e.HTTPStatus() != c.status {
			t.Errorf("%v: no status %d", c.err, c.status)
		}
	}
	err := writ.Conflict("order", "o-1", 3)
	if v, _ := writ.VersionKey.From(err); v != 3 {
		t.Error("version", v)
	}
	if id, _ := writ.IDKey.From(err); id != "o-1" {
		t.Error("id", id)
	}
	if kind, _ := writ.KindKey.From(err); kind != "order" {
		t.Error("kind", kind)
	}
}

func TestRootAndEvents(t *testing.T) {
	at := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	o := PlaceOrder("o-1", "c-1", 10)
	o.Record(&OrderCanceled{Name: "order.canceled", Aggregate: "other", Version: 7, At: at})
	events := o.PullEvents()
	if len(events) != 2 || len(o.PullEvents()) != 0 {
		t.Fatal(events)
	}
	placed := events[0]
	if placed.AggregateID() != "o-1" || placed.AggregateVersion() != 1 || placed.OccurredAt().IsZero() {
		t.Errorf("placed %+v", placed)
	}
	if c := events[1]; c.AggregateID() != "other" || c.AggregateVersion() != 7 || !c.OccurredAt().Equal(at) {
		t.Errorf("kept fields %+v", c)
	}

	loaded := &Order{Root: writ.LoadRoot("o-1", 4)}
	if loaded.Version() != 4 || loaded.Next() != 5 {
		t.Fatal(loaded.Version(), loaded.Next())
	}
	loaded.Record(plainEvent{})
	writ.Track(t.Context(), loaded) // no collector: the events are dropped
	if loaded.Version() != 5 || len(loaded.PullEvents()) != 0 {
		t.Fatal("track without a collector", loaded.Version())
	}
}

// plainEvent implements writ.Event without EventMeta.
type plainEvent struct{}

func (plainEvent) EventName() string       { return "plain" }
func (plainEvent) AggregateID() string     { return "" }
func (plainEvent) AggregateVersion() int64 { return 0 }
func (plainEvent) OccurredAt() time.Time   { return time.Time{} }

func TestCollector(t *testing.T) {
	var c writ.Collector
	ctx := writ.Collect(t.Context(), &c)
	writ.Raise(ctx)
	writ.Raise(ctx, plainEvent{})
	o := PlaceOrder("o-1", "c", 1)
	writ.Track(ctx, o)
	writtest.AssertNames(t, c.Take(), "plain", "order.placed")
	if len(c.Take()) != 0 {
		t.Fatal("take twice")
	}
}

type tx struct{ calls int }

func (x *tx) Tx(ctx context.Context, fn func(context.Context) error) error {
	x.calls++
	return fn(ctx)
}

func TestTransactionAndValidate(t *testing.T) {
	var db tx
	var called bool
	h := writ.Func[Place, int64](func(context.Context, Place) (int64, error) { called = true; return 1, nil })
	c := writ.NewCommand("orders.Place", h, writ.Validate(), writ.Transaction(&db))
	if _, err := c.Handle(t.Context(), Place{}); err == nil || called || db.calls != 0 {
		t.Fatal("invalid input reached the handler", err)
	}
	if _, err := c.Handle(t.Context(), Place{Total: 1}); err != nil || !called || db.calls != 1 {
		t.Fatal(err)
	}
	// Inputs without Validate pass.
	q := writ.NewQuery("q", echo(), writ.Validate())
	if out, _ := q.Handle(t.Context(), "x"); out != "x" {
		t.Fatal(out)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("nil transactor")
		}
	}()
	writ.Transaction(nil)
}

func TestLogLevels(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	fail := func(err error) writ.Func[string, string] {
		return func(context.Context, string) (string, error) { return "", err }
	}
	for _, c := range []struct {
		err   error
		level string
	}{
		{nil, "DEBUG"},
		{writ.ErrNotFound, "INFO"},
		{fmt.Errorf("check: %w", fieldError{}), "INFO"},
		{context.Canceled, "INFO"},
		{errors.New("boom"), "ERROR"},
		{errs.Wrap(errors.New("db"), "x"), "ERROR"},
		{http500{}, "ERROR"},
	} {
		buf.Reset()
		_, _ = writ.NewQuery("q", fail(c.err), writ.Log(logger)).Handle(t.Context(), "")
		if !strings.Contains(buf.String(), "level="+c.level) {
			t.Errorf("%v: %s", c.err, buf.String())
		}
	}
	// A disabled level writes nothing; a nil logger uses the default.
	buf.Reset()
	quiet := slog.New(slog.NewTextHandler(&buf, nil))
	_, _ = writ.NewQuery("q", echo(), writ.Log(quiet)).Handle(t.Context(), "")
	if buf.Len() != 0 {
		t.Error(buf.String())
	}
	if writ.Log(nil) == nil {
		t.Error("nil logger")
	}
}

func TestLogRefusedWhen(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	mine := errors.New("quota exhausted")
	q := writ.NewQuery("q", writ.Func[string, string](func(context.Context, string) (string, error) {
		return "", fmt.Errorf("send: %w", mine)
	}), writ.Log(logger, writ.RefusedWhen(nil), writ.RefusedWhen(func(err error) bool { return errors.Is(err, mine) })))
	_, _ = q.Handle(t.Context(), "")
	if !strings.Contains(buf.String(), "level=INFO") {
		t.Errorf("classified refusal: %s", buf.String())
	}
	buf.Reset()
	_, _ = writ.NewQuery("q", writ.Func[string, string](func(context.Context, string) (string, error) {
		return "", errors.New("boom")
	}), writ.Log(logger, writ.RefusedWhen(func(error) bool { return false }))).Handle(t.Context(), "")
	if !strings.Contains(buf.String(), "level=ERROR") {
		t.Errorf("unclassified failure: %s", buf.String())
	}
}

type loud struct{}

func (loud) Error() string { return "loud" }
func (loud) LogValue() slog.Value {
	return slog.GroupValue(slog.String("message", "loud"), slog.String("stacktrace", "frames"))
}

func TestLogErrorValue(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	fail := writ.Func[string, string](func(context.Context, string) (string, error) { return "", loud{} })
	_, _ = writ.NewQuery("q", fail, writ.Log(logger)).Handle(t.Context(), "")
	if !strings.Contains(buf.String(), "error.stacktrace=frames") {
		t.Errorf("default value: %s", buf.String())
	}
	buf.Reset()
	brief := writ.ErrorValue(func(err error) slog.Value { return slog.StringValue(err.Error()) })
	_, _ = writ.NewQuery("q", fail, writ.Log(logger, writ.ErrorValue(nil), brief)).Handle(t.Context(), "")
	if out := buf.String(); !strings.Contains(out, "error=loud") || strings.Contains(out, "stacktrace") {
		t.Errorf("shaped value: %s", out)
	}
}

func TestAfter(t *testing.T) {
	var ran []string
	after := writ.After(func(_ context.Context, call writ.Call) { ran = append(ran, call.Operation) })
	if _, err := writ.NewCommand("ok", echo(), after).Handle(t.Context(), "x"); err != nil {
		t.Fatal(err)
	}
	fail := writ.Func[string, string](func(context.Context, string) (string, error) { return "", errors.New("boom") })
	if _, err := writ.NewCommand("fail", fail, after).Handle(t.Context(), "x"); err == nil {
		t.Fatal("no error")
	}
	if strings.Join(ran, ",") != "ok" {
		t.Errorf("ran after %v", ran)
	}
	defer func() {
		if recover() == nil {
			t.Error("accepted a nil function")
		}
	}()
	writ.After(nil)
}

func TestRaiseSetsTheTime(t *testing.T) {
	var c writ.Collector
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	writ.Raise(writ.Collect(t.Context(), &c), &writ.EventMeta{Name: "batch.done"}, &writ.EventMeta{Name: "kept", At: at})
	events := c.Take()
	if len(events) != 2 || events[0].OccurredAt().IsZero() || !events[1].OccurredAt().Equal(at) {
		t.Errorf("events: %+v", events)
	}
}

func TestCollecting(t *testing.T) {
	if writ.Collecting(t.Context()) {
		t.Error("a bare context collects")
	}
	var c writ.Collector
	if !writ.Collecting(writ.Collect(t.Context(), &c)) {
		t.Error("a context with a collector does not collect")
	}
}

// Ticket declares its own ID, of another type, which shadows Root's.
type Ticket struct {
	writ.Root
	ID [2]byte
}

func TestAggregateWithItsOwnID(t *testing.T) {
	repo := writtest.NewRepo[Ticket]("ticket")
	tk := &Ticket{Root: writ.NewRoot("t-1"), ID: [2]byte{1, 2}}
	tk.Record(&writ.EventMeta{Name: "ticket.opened"})
	var c writ.Collector
	if err := repo.Save(writ.Collect(t.Context(), &c), tk); err != nil {
		t.Fatal(err)
	}
	if writ.IDOf(tk) != "t-1" || writ.VersionOf(tk) != 1 || tk.Root.ID() != "t-1" {
		t.Errorf("root: %q %d", writ.IDOf(tk), writ.VersionOf(tk))
	}
	got, err := repo.Load(t.Context(), "t-1")
	if err != nil || got.ID != [2]byte{1, 2} {
		t.Fatal(got, err)
	}
	if events := c.Take(); len(events) != 1 || events[0].AggregateID() != "t-1" {
		t.Errorf("events: %v", events)
	}
}

// fakeTx is a Transactor without a database.
type fakeTx struct{ commits, rollbacks int }

func (f *fakeTx) Tx(ctx context.Context, fn func(context.Context) error) error {
	if err := fn(ctx); err != nil {
		f.rollbacks++
		return err
	}
	f.commits++
	return nil
}

func TestCommitTo(t *testing.T) {
	var tx fakeTx
	var got []string
	sink := func(_ context.Context, events []writ.Event) error {
		for _, e := range events {
			got = append(got, e.EventName())
		}
		if len(events) == 1 && events[0].EventName() == "ticket.refused" {
			return errors.New("refused by the sink")
		}
		return nil
	}
	cmd := writ.NewCommand("tickets.Open", writ.Func[string, struct{}](func(ctx context.Context, name string) (struct{}, error) {
		if name == "" {
			return struct{}{}, errors.New("no name")
		}
		writ.Raise(ctx, &writ.EventMeta{Name: name, Aggregate: "t-1"})
		return struct{}{}, nil
	}), writ.CommitTo(&tx, sink))
	for _, in := range []string{"ticket.opened", "", "ticket.refused"} {
		_, _ = cmd.Handle(t.Context(), in)
	}
	if tx.commits != 1 || tx.rollbacks != 2 || strings.Join(got, ",") != "ticket.opened,ticket.refused" {
		t.Errorf("commits %d, rollbacks %d, events %v", tx.commits, tx.rollbacks, got)
	}
	for name, f := range map[string]func(){
		"nil transactor": func() { writ.CommitTo(nil, sink) },
		"no sink":        func() { writ.CommitTo(&tx) },
		"nil sink":       func() { writ.CommitTo(&tx, nil) },
		"nil OnSuccess":  func() { writ.OnSuccess[string, string](nil) },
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

func TestOnSuccess(t *testing.T) {
	var seen []string
	on := writ.OnSuccess(func(_ context.Context, in, out string) { seen = append(seen, in+"="+out) })
	if _, err := writ.NewCommand("ok", echo(), on).Handle(t.Context(), "x"); err != nil {
		t.Fatal(err)
	}
	fail := writ.Func[string, string](func(context.Context, string) (string, error) { return "", errors.New("boom") })
	if _, err := writ.NewCommand("fail", fail, on).Handle(t.Context(), "y"); err == nil {
		t.Fatal("no error")
	}
	if strings.Join(seen, ",") != "x=x" {
		t.Errorf("seen %v", seen)
	}
}

type http500 struct{}

func (http500) Error() string   { return "internal" }
func (http500) HTTPStatus() int { return 500 }

func TestPrincipal(t *testing.T) {
	p := writ.Principal{Subject: "u", Roles: []string{"a"}, OrgRoles: []string{"owner"}, Scopes: []string{"read", "write"}}
	if !p.HasRole("x", "a") || p.HasRole("x") || !p.HasOrgRole("owner") || p.HasOrgRole() {
		t.Error("roles")
	}
	if !p.HasScope("read", "write") || p.HasScope("read", "admin") || !p.HasScope() {
		t.Error("scopes")
	}
	if _, ok := writ.PrincipalFrom(writ.WithPrincipal(t.Context(), writ.Principal{})); ok {
		t.Error("a principal without a subject")
	}

	who := writ.Func[struct{}, string](func(ctx context.Context, _ struct{}) (string, error) {
		p, _ := writ.PrincipalFrom(ctx)
		return p.Subject, nil
	})
	found := func(subject string) func(context.Context) (writ.Principal, bool) {
		return func(context.Context) (writ.Principal, bool) { return writ.Principal{Subject: subject}, subject != "" }
	}
	required := writ.NewQuery("q", who, writ.Authenticate(found(""), true))
	if _, err := required.Handle(t.Context(), struct{}{}); !errors.Is(err, writ.ErrUnauthenticated) {
		t.Error(err)
	}
	if s, _ := required.Handle(writ.WithPrincipal(t.Context(), writ.Principal{Subject: "kept"}), struct{}{}); s != "kept" {
		t.Error("replaced the context's principal", s)
	}
	optional := writ.NewQuery("q", who, writ.Authenticate(found(""), false))
	if s, err := optional.Handle(t.Context(), struct{}{}); s != "" || err != nil {
		t.Error(s, err)
	}
	filled := writ.NewQuery("q", who, writ.Authenticate(found("u-9"), true))
	if s, _ := filled.Handle(t.Context(), struct{}{}); s != "u-9" {
		t.Error(s)
	}
	for _, f := range []func(){
		func() { writ.Authenticate(nil, false) },
		func() { writ.Authorize(nil) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("accepted nil")
				}
			}()
			f()
		}()
	}
}

func TestRepo(t *testing.T) {
	ctx := t.Context()
	orders := writtest.NewRepo[Order]("order")
	if _, err := orders.Load(ctx, "o-1"); !errors.Is(err, writ.ErrNotFound) {
		t.Fatal(err)
	}
	stale := &Order{Root: writ.LoadRoot("o-1", 2)}
	if err := orders.Save(ctx, stale); !errors.Is(err, writ.ErrConflict) {
		t.Fatal("saved a loaded aggregate that is not stored", err)
	}
	o := PlaceOrder("o-1", "c", 5)
	if err := orders.Save(ctx, o); err != nil || o.Version() != 1 {
		t.Fatal(err, o.Version())
	}
	if err := orders.Save(ctx, PlaceOrder("o-1", "c", 5)); !errors.Is(err, writ.ErrConflict) {
		t.Fatal("inserted twice", err)
	}
	loaded, _ := orders.Load(ctx, "o-1")
	loaded.Status = "changed"
	if again, _ := orders.Load(ctx, "o-1"); again.Status != "placed" {
		t.Fatal("Load shares the stored aggregate")
	}
	orders.Put(&Order{Root: writ.LoadRoot("o-2", 9)})
	if orders.Len() != 2 {
		t.Fatal(orders.Len())
	}
	writtest.AssertNames(t, orders.Events(), "order.placed")

	var rec writtest.Recorder
	failing := writ.Func[string, struct{}](func(ctx context.Context, id string) (struct{}, error) {
		o, _ := orders.Load(ctx, id)
		_ = o.Cancel("x")
		if err := orders.Save(ctx, o); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, errors.New("failed after saving")
	})
	cancel := writ.NewCommand("c", failing, rec.Middleware())
	if _, err := cancel.Handle(ctx, "o-1"); err == nil {
		t.Fatal("no error")
	}
	if len(rec.Events()) != 0 {
		t.Fatal("kept the events of a failed command")
	}
	writtest.AssertNames(t, orders.Events(), "order.placed", "order.canceled")
	if _, ok := writtest.Find[*OrderCanceled](orders.Events()); !ok {
		t.Error("find")
	}
	if _, ok := writtest.Find[*OrderCanceled](nil); ok {
		t.Error("found in nothing")
	}
	if writtest.Names(rec.Take()) == nil || rec.Take() != nil {
		t.Error("take")
	}

	var ft fakeT
	writtest.AssertNames(&ft, orders.Events(), "order.placed")
	if !ft.failed {
		t.Error("AssertNames passed")
	}
}

type fakeT struct {
	testing.TB
	failed bool
}

func (f *fakeT) Helper()               {}
func (f *fakeT) Errorf(string, ...any) { f.failed = true }
