package writ

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// Transactor runs a function in a transaction that the function's context
// carries, joining one that ctx already carries. *cask.DB from
// github.com/luminyra/cask implements it.
type Transactor interface {
	Tx(ctx context.Context, fn func(context.Context) error) error
}

// Transaction runs each call in a transaction of db, so that every
// repository that uses the context writes in it. The transaction commits
// when the handler returns nil and rolls back otherwise. A transactor that
// retries on serialization failures, as cask does, runs the handler again,
// so the handler must load what it changes inside the call.
//
// For commands whose events go to an outbox, use the middleware of
// github.com/luminyra/writ/durable instead, which runs the transaction
// itself.
func Transaction(db Transactor) Middleware {
	if db == nil {
		panic("writ: Transaction needs a transactor")
	}
	return func(ctx context.Context, _ Call, next func(context.Context) error) error {
		return db.Tx(ctx, next)
	}
}

// Validate runs the Validate method of an input that has one, the
// convention of github.com/luminyra/veto, and returns its error without
// calling the handler. Inputs without the method pass. Put it outside
// [Transaction], so that invalid input opens no transaction.
func Validate() Middleware {
	return func(ctx context.Context, call Call, next func(context.Context) error) error {
		if v, ok := call.Input.(interface{ Validate() error }); ok {
			if err := v.Validate(); err != nil {
				return err
			}
		}
		return next(ctx)
	}
}

// Log writes one record per call to logger: at debug level when the call
// succeeds, at info level when it is refused with an error whose
// HTTPStatus method reports a 4xx status, such as [ErrNotFound], with a
// validation error or when the caller canceled it, and at error level
// otherwise. Records carry the
// operation, the kind, the duration and the error, and are written with
// the call's context, so a handler from github.com/luminyra/obs adds the
// request's attributes.
func Log(logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(ctx context.Context, call Call, next func(context.Context) error) error {
		start := time.Now()
		err := next(ctx)
		level := slog.LevelDebug
		switch {
		case err == nil:
		case refused(err):
			level = slog.LevelInfo
		default:
			level = slog.LevelError
		}
		if !logger.Enabled(ctx, level) {
			return err
		}
		attrs := []slog.Attr{
			slog.String("operation", call.Operation), slog.String("kind", string(call.Kind)),
			slog.Duration("duration", time.Since(start)),
		}
		msg := string(call.Kind) + " succeeded"
		if err != nil {
			msg = string(call.Kind) + " failed"
			attrs = append(attrs, slog.Any("error", err))
		}
		logger.LogAttrs(ctx, level, msg, attrs...)
		return err
	}
}

// refused reports whether err is the caller's doing: a status in the 4xx
// range, a validation error, which reports its fields, or a canceled call.
func refused(err error) bool {
	if errors.Is(err, context.Canceled) {
		return true
	}
	if e, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err); ok {
		status := e.HTTPStatus()
		return status >= 400 && status < 500
	}
	_, ok := errors.AsType[interface {
		error
		Field() string
	}](err)
	return ok
}
