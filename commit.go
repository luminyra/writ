package writ

import "context"

// Sink takes the domain events of a command inside the command's
// transaction, which ctx carries, before it commits. Its writes commit or
// roll back with the command, and an error rolls the command back. Like
// the command, it runs again when the transactor retries the transaction.
// An application writes one for an audit log or a queue of its own;
// Outbox of github.com/luminyra/writ/writsql is the sink that stages
// integration messages in a dove outbox.
type Sink func(ctx context.Context, events []Event) error

// CommitTo runs each call of a command in a transaction of tx and, when
// the command succeeds, hands the events its aggregates recorded, through
// [Track] and [Raise], to each sink in turn, in the same transaction.
// Sinks run even when there are no events, so one can also write a row
// per command; one that only cares about events returns early. A call
// whose context already carries a transaction of tx joins it.
//
// CommitTo needs nothing but a [Transactor], such as *cask.DB or a fake
// store's in unit tests, so a service whose events stay in its own tables
// needs no messaging dependency.
func CommitTo(tx Transactor, sinks ...Sink) Middleware {
	if tx == nil || len(sinks) == 0 {
		panic("writ: CommitTo needs a transactor and a sink")
	}
	for _, s := range sinks {
		if s == nil {
			panic("writ: CommitTo needs non-nil sinks")
		}
	}
	return func(ctx context.Context, _ Call, next func(context.Context) error) error {
		return tx.Tx(ctx, func(ctx context.Context) error {
			var c Collector
			if err := next(Collect(ctx, &c)); err != nil {
				return err
			}
			events := c.Take()
			for _, s := range sinks {
				if err := s(ctx, events); err != nil {
					return err
				}
			}
			return nil
		})
	}
}

// OnSuccess returns a decorator that calls fn with the input and the
// result of each call that succeeds, after the layers inside it. Put it
// outside the transaction layer, so that fn runs after the commit, for an
// effect that needs the result, such as announcing the revision a command
// published. fn cannot fail the call. Use [After] when the result does not
// matter; both run before an outer transaction that the call joined
// commits.
func OnSuccess[In, Out any](fn func(ctx context.Context, in In, out Out)) Decorator[In, Out] {
	if fn == nil {
		panic("writ: OnSuccess needs a function")
	}
	return func(_ Info, next Handler[In, Out]) Handler[In, Out] {
		return Func[In, Out](func(ctx context.Context, in In) (Out, error) {
			out, err := next.Handle(ctx, in)
			if err == nil {
				fn(ctx, in, out)
			}
			return out, err
		})
	}
}
