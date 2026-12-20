package writ

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Handler handles one use case: a command that changes state, or a query
// that reads it. A use case is a type with a Handle method, usually a
// struct holding the repositories it needs.
type Handler[In, Out any] interface {
	Handle(ctx context.Context, in In) (Out, error)
}

// Command is a handler that changes state. It is the same type as
// [Handler]; the name says what the handler is for.
type Command[C, R any] = Handler[C, R]

// Query is a handler that reads state without changing it. It is the same
// type as [Handler]; the name says what the handler is for.
type Query[Q, R any] = Handler[Q, R]

// Func adapts a function to a [Handler].
type Func[In, Out any] func(context.Context, In) (Out, error)

// Handle calls f.
func (f Func[In, Out]) Handle(ctx context.Context, in In) (Out, error) { return f(ctx, in) }

// Kind says whether a handler is a command or a query.
type Kind string

const (
	// CommandKind marks a handler built with [NewCommand].
	CommandKind Kind = "command"
	// QueryKind marks a handler built with [NewQuery].
	QueryKind Kind = "query"
)

// Info describes a handler built with [NewCommand] or [NewQuery].
type Info struct {
	// Operation is the stable name of the use case, such as
	// "orders.PlaceOrder". Spans, metrics and logs use it, so keep it
	// short, constant and free of identifiers.
	Operation string
	// Kind is CommandKind or QueryKind.
	Kind Kind
}

// Call is one call of a handler, as a [Middleware] sees it.
type Call struct {
	Info
	// Input is the command or query, as the handler receives it.
	Input any
}

// Layer is one layer of a handler's chain: a [Middleware], for a concern
// that works the same for every handler, or a [Decorator], for one that
// needs the handler's input and output types.
type Layer interface{ layer() }

// Middleware wraps every call of a handler, whatever its types, such as
// to trace, log, validate or run it in a transaction. It calls next to
// run the rest of the chain, at most once unless it retries, and returns
// next's error or its own. A Middleware that returns nil without calling
// next makes the handler return its zero result.
type Middleware func(ctx context.Context, call Call, next func(context.Context) error) error

func (Middleware) layer() {}

// Decorator wraps a handler with typed code, such as one that replays a
// stored result. It is called once, when the chain is built, with the
// handler's Info; the handler it returns runs on every call. A Decorator
// of other types than the handler's makes [NewCommand] and [NewQuery]
// panic.
type Decorator[In, Out any] func(info Info, next Handler[In, Out]) Handler[In, Out]

func (Decorator[In, Out]) layer() {}

// NewCommand names a command handler and wraps it in layers. The layers
// run from the outside in: layers[0] sees the call first and the result
// last. Nil layers are skipped. NewCommand panics for an empty operation,
// a nil handler or a Decorator of other types, which are programming
// errors.
func NewCommand[C, R any](operation string, h Handler[C, R], layers ...Layer) Command[C, R] {
	return chain(Info{Operation: operation, Kind: CommandKind}, h, layers)
}

// NewQuery is [NewCommand] for a query handler.
func NewQuery[Q, R any](operation string, h Handler[Q, R], layers ...Layer) Query[Q, R] {
	return chain(Info{Operation: operation, Kind: QueryKind}, h, layers)
}

func chain[In, Out any](info Info, h Handler[In, Out], layers []Layer) Handler[In, Out] {
	if info.Operation == "" || h == nil {
		panic("writ: a " + string(info.Kind) + " needs an operation name and a handler")
	}
	for i, layer := range slices.Backward(layers) {
		switch l := layer.(type) {
		case nil:
		case Middleware:
			if l != nil {
				h = wrapped[In, Out]{l, info, h}
			}
		case Decorator[In, Out]:
			if l != nil {
				h = l(info, h)
			}
		default:
			panic(fmt.Sprintf("writ: %s %s: layer %d is a %T, not a writ.Decorator[%s, %s]",
				info.Kind, info.Operation, i, l, typeName[In](), typeName[Out]()))
		}
	}
	return h
}

// wrapped runs a handler inside a Middleware.
type wrapped[In, Out any] struct {
	mw   Middleware
	info Info
	next Handler[In, Out]
}

// Handle returns the inner result with the middleware's error when that
// error is, or wraps, the one the inner handler returned: a handler that
// fails can return what it knows, such as the record it refused to change,
// through layers that pass its error on. When the middleware fails on its
// own, the result is the zero value.
func (w wrapped[In, Out]) Handle(ctx context.Context, in In) (Out, error) {
	var out Out
	var inner error
	err := w.mw(ctx, Call{Info: w.info, Input: in}, func(ctx context.Context) error {
		out, inner = w.next.Handle(ctx, in)
		return inner
	})
	if err != nil && (inner == nil || !errors.Is(err, inner)) {
		var zero Out
		return zero, err
	}
	return out, err
}

// typeName returns the name of T, such as "orders.PlaceOrder".
func typeName[T any]() string {
	return strings.TrimPrefix(fmt.Sprintf("%T", (*T)(nil)), "*")
}
