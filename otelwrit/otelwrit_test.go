package otelwrit_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/otelwrit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type fieldError struct{}

func (fieldError) Error() string { return "invalid" }
func (fieldError) Field() string { return "name" }

func TestMiddleware(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	spans := tracetest.NewSpanRecorder()
	ins := telemetry.New(
		telemetry.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))),
		telemetry.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))),
	)
	fail := func(err error) writ.Func[string, string] {
		return func(context.Context, string) (string, error) { return "", err }
	}
	errRefused := errors.New("user u-1 may not")
	cases := []struct {
		err     error
		want    string
		refused bool
	}{
		{nil, "", false},
		{writ.NotFound("order", "o-1"), "WRIT_NOT_FOUND", true},
		{fmt.Errorf("check: %w", fieldError{}), "validation", true},
		{context.DeadlineExceeded, "context.DeadlineExceeded", false},
		{context.Canceled, "context.Canceled", true},
		{errors.New("boom"), "_OTHER", false},
		{errRefused, "_OTHER", true},
	}
	mw := otelwrit.Middleware(ins, otelwrit.RefusedWhen(func(err error) bool { return errors.Is(err, errRefused) }), otelwrit.RefusedWhen(nil))
	for _, c := range cases {
		q := writ.NewQuery("orders.Get", fail(c.err), mw)
		if _, err := q.Handle(t.Context(), "o-1"); !errors.Is(err, c.err) {
			t.Fatal(err)
		}
	}
	ended := spans.Ended()
	if len(ended) != len(cases) {
		t.Fatalf("%d spans", len(ended))
	}
	for i, c := range cases {
		s := ended[i]
		if s.Name() != "orders.Get" {
			t.Error(s.Name())
		}
		var errType string
		for _, a := range s.Attributes() {
			if a.Key == otelwrit.ErrorTypeKey {
				errType = a.Value.AsString()
			}
		}
		failed := c.err != nil && !c.refused
		if errType != c.want || failed != (s.Status().Code == codes.Error) {
			t.Errorf("case %d: error.type %q, status %v", i, errType, s.Status())
		}
		// The status tells the error's type, never its message, and a
		// refusal records no error event.
		if failed && s.Status().Description != c.want || !failed && len(s.Events()) != 0 {
			t.Errorf("case %d: status %v, events %v", i, s.Status(), s.Events())
		}
	}
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(t.Context(), &rm); err != nil {
		t.Fatal(err)
	}
	m := rm.ScopeMetrics[0].Metrics[0]
	// The two _OTHER errors share a series.
	if m.Name != "writ.call.duration" || len(m.Data.(metricdata.Histogram[float64]).DataPoints) != len(cases)-1 {
		t.Fatalf("%+v", m)
	}
}

type refusingMeter struct{ noop.Meter }

func (refusingMeter) Float64Histogram(string, ...metric.Float64HistogramOption) (metric.Float64Histogram, error) {
	return nil, errors.New("refused")
}

type refusingProvider struct{ noop.MeterProvider }

func (refusingProvider) Meter(string, ...metric.MeterOption) metric.Meter { return refusingMeter{} }

func TestRefusedInstrument(t *testing.T) {
	var reported error
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { reported = err }))
	defer otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { t.Log(err) }))
	mw := otelwrit.Middleware(telemetry.New(telemetry.WithMeterProvider(refusingProvider{})))
	if reported == nil {
		t.Fatal("not reported")
	}
	q := writ.NewQuery("q", writ.Func[string, string](func(_ context.Context, s string) (string, error) { return s, nil }), mw)
	if out, err := q.Handle(t.Context(), "x"); out != "x" || err != nil {
		t.Fatal(out, err)
	}
}

func TestNilInstruments(t *testing.T) {
	if otelwrit.Middleware(nil) != nil {
		t.Fatal("a nil Instruments gave a middleware")
	}
	q := writ.NewQuery("q", writ.Func[string, string](func(_ context.Context, s string) (string, error) { return s, nil }), otelwrit.Middleware(nil))
	if out, err := q.Handle(t.Context(), "x"); err != nil || out != "x" {
		t.Fatal(out, err)
	}
}
