// Package otelwrit traces and measures the commands and queries of
// github.com/luminyra/writ with OpenTelemetry, using the providers of a
// [telemetry.Instruments]. It is a separate module so that writ itself
// depends on no telemetry.
//
//	place := writ.NewCommand("orders.PlaceOrder", handler, otelwrit.Middleware(ins), writ.Validate(), ...)
//
// Put it first, so that its span covers the other layers, including the
// transaction.
package otelwrit

import (
	"context"
	"errors"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/writ"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/luminyra/writ/otelwrit"

// Attribute keys of the spans and metrics.
const (
	// OperationKey is the use case's operation name.
	OperationKey = attribute.Key("writ.operation")
	// KindKey is command or query.
	KindKey = attribute.Key("writ.kind")
	// ErrorTypeKey is the errs code of a failed call, such as
	// WRIT_NOT_FOUND, "validation" for a validation error, the name of a
	// context error, or _OTHER.
	ErrorTypeKey = attribute.Key("error.type")
)

// Boundaries of the duration histogram, in seconds.
var buckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// Middleware returns a writ middleware that runs each call in an internal
// span named after the operation, with writ.operation and writ.kind, and
// records its duration with the meter provider of ins:
//
//	writ.call.duration  s  histogram, by writ.operation, writ.kind and, for failures, error.type
//
// A failed call sets the span's status to Error and records the error.
// A nil ins returns a nil middleware, which writ skips, for a service
// whose telemetry is off.
func Middleware(ins *telemetry.Instruments) writ.Middleware {
	if ins == nil {
		return nil
	}
	tracer := ins.TracerProvider().Tracer(scope)
	duration, err := ins.MeterProvider().Meter(scope).Float64Histogram("writ.call.duration", metric.WithUnit("s"),
		metric.WithDescription("Duration of commands and queries, by operation, kind and error type."),
		metric.WithExplicitBucketBoundaries(buckets...))
	if err != nil {
		otel.Handle(err)
		duration = noop.Float64Histogram{}
	}
	return func(ctx context.Context, call writ.Call, next func(context.Context) error) error {
		attrs := []attribute.KeyValue{OperationKey.String(call.Operation), KindKey.String(string(call.Kind))}
		ctx, span := tracer.Start(ctx, call.Operation, trace.WithSpanKind(trace.SpanKindInternal), trace.WithAttributes(attrs...))
		start := time.Now()
		err := next(ctx)
		if err != nil {
			kind := errorType(err)
			attrs = append(attrs, ErrorTypeKey.String(kind))
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
			span.SetAttributes(ErrorTypeKey.String(kind))
		}
		span.End()
		duration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributeSet(attribute.NewSet(attrs...)))
		return err
	}
}

// errorType returns a low-cardinality error type.
func errorType(err error) string {
	if code, ok := errs.Code.From(err); ok {
		return code
	}
	if _, ok := errors.AsType[interface {
		error
		Field() string
	}](err); ok {
		return "validation"
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "context.DeadlineExceeded"
	case errors.Is(err, context.Canceled):
		return "context.Canceled"
	}
	return "_OTHER"
}
