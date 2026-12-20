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
// For commands whose events go to an outbox, use Commit or CommitTo of
// github.com/luminyra/writ/writsql instead, which run the transaction
// themselves.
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

// LogOption configures [Log].
type LogOption func(*logConfig)

type logConfig struct {
	refused []func(error) bool
	value   func(error) slog.Value
}

// RefusedWhen makes [Log] treat the errors that fn reports as refusals,
// logged at info level, in addition to the ones it recognizes itself. Use
// it for an application's own error types that carry no HTTP status.
func RefusedWhen(fn func(error) bool) LogOption {
	return func(c *logConfig) {
		if fn != nil {
			c.refused = append(c.refused, fn)
		}
	}
}

// ErrorValue makes [Log] write fn(err) as the record's error attribute
// instead of the error itself. By default the error is logged as is, so
// an error that implements [slog.LogValuer], such as one from
// github.com/luminyra/errs, writes all its attributes, including its stack
// trace. Return slog.StringValue(err.Error()) to log only the message.
func ErrorValue(fn func(error) slog.Value) LogOption {
	return func(c *logConfig) {
		if fn != nil {
			c.value = fn
		}
	}
}

// Log writes one record per call to logger: at debug level when the call
// succeeds, at info level when it is refused, and at error level
// otherwise. A call is refused when its error has an HTTPStatus method
// that reports a 4xx status, such as [ErrNotFound], is a validation error,
// which reports its field, when the caller canceled it, or when a
// [RefusedWhen] function says so. Records carry the operation, the kind,
// the duration and the error, shaped by [ErrorValue] if given, and are written with the call's context, so
// a handler from github.com/luminyra/obs adds the request's attributes.
func Log(logger *slog.Logger, opts ...LogOption) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	var cfg logConfig
	for _, opt := range opts {
		opt(&cfg)
	}
	return func(ctx context.Context, call Call, next func(context.Context) error) error {
		start := time.Now()
		err := next(ctx)
		level := slog.LevelDebug
		switch {
		case err == nil:
		case refused(err) || cfg.refuses(err):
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
			if cfg.value != nil {
				attrs = append(attrs, slog.Attr{Key: "error", Value: cfg.value(err)})
			} else {
				attrs = append(attrs, slog.Any("error", err))
			}
		}
		logger.LogAttrs(ctx, level, msg, attrs...)
		return err
	}
}

func (c *logConfig) refuses(err error) bool {
	for _, fn := range c.refused {
		if fn(err) {
			return true
		}
	}
	return false
}

// After runs fn once the rest of the chain returned nil, with the call's
// context. Put it outside the transaction layer, so that fn runs after the
// commit: for a notification, a cache eviction or another effect that must
// not happen when the command fails. fn cannot fail the call. When the
// call joins a transaction that its context already carries, the outer
// transaction may still roll back; for effects that must wait for it, use
// the AfterCommit method of *cask.DB inside the handler instead.
func After(fn func(ctx context.Context, call Call)) Middleware {
	if fn == nil {
		panic("writ: After needs a function")
	}
	return func(ctx context.Context, call Call, next func(context.Context) error) error {
		if err := next(ctx); err != nil {
			return err
		}
		fn(ctx, call)
		return nil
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
