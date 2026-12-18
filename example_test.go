package writ_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/luminyra/writ"
	"github.com/luminyra/writ/writtest"
)

// Order is an aggregate: a writ.Root and the state the domain guards.
type Order struct {
	writ.Root
	Customer string
	Total    int64
	Status   string
}

// OrderPlaced and OrderCanceled are its domain events.
type OrderPlaced struct {
	writ.EventMeta
	Customer string `json:"customer"`
	Total    int64  `json:"total"`
}

type OrderCanceled struct {
	writ.EventMeta
	Reason string `json:"reason"`
}

var errNotPlaced = errors.New("only a placed order can be canceled")

// PlaceOrder creates an order and records that it was placed.
func PlaceOrder(id, customer string, total int64) *Order {
	o := &Order{Root: writ.NewRoot(id), Customer: customer, Total: total, Status: "placed"}
	o.Record(&OrderPlaced{Name: "order.placed", Customer: customer, Total: total})
	return o
}

// Cancel enforces a rule of the domain, then records the change.
func (o *Order) Cancel(reason string) error {
	if o.Status != "placed" {
		return errNotPlaced
	}
	o.Status = "canceled"
	o.Record(&OrderCanceled{Name: "order.canceled", Reason: reason})
	return nil
}

// Orders is what the use cases need of the repository.
type Orders interface {
	Load(ctx context.Context, id string) (*Order, error)
	Save(ctx context.Context, o *Order) error
}

// Place is a command: the input, its validation, and the handler.
type Place struct {
	ID       string
	Customer string
	Total    int64
}

func (c Place) Validate() error {
	if c.Total <= 0 {
		return errors.New("total must be positive")
	}
	return nil
}

type PlaceHandler struct{ Orders Orders }

// Handle returns the order's version, which a client can pass to a query
// that must see this write.
func (h PlaceHandler) Handle(ctx context.Context, c Place) (int64, error) {
	o := PlaceOrder(c.ID, c.Customer, c.Total)
	if err := h.Orders.Save(ctx, o); err != nil {
		return 0, err
	}
	return o.Version(), nil
}

// Cancel is another command, written as a function.
type Cancel struct{ ID, Reason string }

func cancelHandler(orders Orders) writ.Func[Cancel, struct{}] {
	return func(ctx context.Context, c Cancel) (struct{}, error) {
		o, err := orders.Load(ctx, c.ID)
		if err != nil {
			return struct{}{}, err
		}
		if err := o.Cancel(c.Reason); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, orders.Save(ctx, o)
	}
}

// Place an order and cancel it with commands, and see the events that
// would go to the outbox.
func Example() {
	ctx := context.Background()
	orders := writtest.NewRepo[Order]("order")
	var outbox writtest.Recorder // in production: writsql.Commit(db, box, mapper)

	place := writ.NewCommand("orders.Place", PlaceHandler{orders},
		writ.Validate(), outbox.Middleware())
	cancel := writ.NewCommand("orders.Cancel", cancelHandler(orders),
		outbox.Middleware())

	version, err := place.Handle(ctx, Place{ID: "o-1", Customer: "c-7", Total: 1200})
	fmt.Println("placed at version", version, err)

	_, err = place.Handle(ctx, Place{ID: "o-2", Total: 0})
	fmt.Println(err)

	_, err = cancel.Handle(ctx, Cancel{ID: "o-1", Reason: "changed my mind"})
	fmt.Println("canceled:", err)
	_, err = cancel.Handle(ctx, Cancel{ID: "o-1"})
	fmt.Println(err)
	_, err = cancel.Handle(ctx, Cancel{ID: "o-9"})
	fmt.Println(errors.Is(err, writ.ErrNotFound))

	for _, e := range outbox.Events() {
		fmt.Println(e.EventName(), e.AggregateID(), e.AggregateVersion())
	}
	// Output:
	// placed at version 1 <nil>
	// total must be positive
	// canceled: <nil>
	// only a placed order can be canceled
	// true
	// order.placed o-1 1
	// order.canceled o-1 2
}

// Two commands that load the same version of an aggregate race; the second
// save is refused with ErrConflict.
func ExampleConflict() {
	ctx := context.Background()
	orders := writtest.NewRepo[Order]("order")
	_ = orders.Save(ctx, PlaceOrder("o-1", "c-7", 1200))

	first, _ := orders.Load(ctx, "o-1")
	second, _ := orders.Load(ctx, "o-1")
	_ = first.Cancel("duplicate")
	fmt.Println(orders.Save(ctx, first))
	second.Total = 900
	err := orders.Save(ctx, second)
	fmt.Println(errors.Is(err, writ.ErrConflict), err)
	// Output:
	// <nil>
	// true order "o-1" at version 1: writ: version conflict
}

// Layers run from the outside in. A Decorator sees the typed input and
// result; a Middleware sees every call the same way.
func ExampleNewQuery() {
	get := writ.Func[string, string](func(_ context.Context, id string) (string, error) {
		return "order " + id, nil
	})
	trace := func(name string) writ.Middleware {
		return func(ctx context.Context, call writ.Call, next func(context.Context) error) error {
			fmt.Println(name, "before", call.Operation, call.Kind, call.Input)
			err := next(ctx)
			fmt.Println(name, "after")
			return err
		}
	}
	upper := writ.Decorator[string, string](func(_ writ.Info, next writ.Handler[string, string]) writ.Handler[string, string] {
		return writ.Func[string, string](func(ctx context.Context, id string) (string, error) {
			out, err := next.Handle(ctx, id)
			return "[" + out + "]", err
		})
	})
	q := writ.NewQuery("orders.Get", get, trace("outer"), upper, trace("inner"))
	out, _ := q.Handle(context.Background(), "o-1")
	fmt.Println(out)
	// Output:
	// outer before orders.Get query o-1
	// inner before orders.Get query o-1
	// inner after
	// outer after
	// [order o-1]
}

// Authenticate finds the caller, and Authorize checks a policy before the
// handler runs.
func ExampleAuthorize() {
	whoami := writ.Func[struct{}, string](func(ctx context.Context, _ struct{}) (string, error) {
		p, _ := writ.PrincipalFrom(ctx)
		return p.Subject, nil
	})
	admins := writ.Authorize(func(p writ.Principal) error {
		if !p.HasRole("admin") {
			return writ.ErrForbidden
		}
		return nil
	})
	q := writ.NewQuery("admin.WhoAmI", whoami, admins)

	_, err := q.Handle(context.Background(), struct{}{})
	fmt.Println(err)
	_, err = q.Handle(writ.WithPrincipal(context.Background(), writ.Principal{Subject: "u-1"}), struct{}{})
	fmt.Println(err)
	who, err := q.Handle(writ.WithPrincipal(context.Background(), writ.Principal{Subject: "u-2", Roles: []string{"admin"}}), struct{}{})
	fmt.Println(who, err)
	// Output:
	// writ: unauthenticated
	// writ: forbidden
	// u-2 <nil>
}

// Log writes a record per call, at a level that depends on the outcome.
func ExampleLog() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			// Keep the output stable: errs logs an error as a group with
			// its stack, and the time and duration vary.
			if a.Key == slog.TimeKey || a.Key == "duration" || len(groups) > 0 && a.Key != "code" {
				return slog.Attr{}
			}
			return a
		},
	}))
	get := writ.Func[string, string](func(_ context.Context, id string) (string, error) {
		if id == "" {
			return "", writ.NotFound("order", id)
		}
		return id, nil
	})
	q := writ.NewQuery("orders.Get", get, writ.Log(logger))
	_, _ = q.Handle(context.Background(), "o-1")
	_, _ = q.Handle(context.Background(), "")
	// Output:
	// level=DEBUG msg="query succeeded" operation=orders.Get kind=query
	// level=INFO msg="query failed" operation=orders.Get kind=query error.code=WRIT_NOT_FOUND
}
