package otelwrit_test

import (
	"context"
	"fmt"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/writ"
	"github.com/luminyra/writ/otelwrit"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// Trace a query, then read its span as a backend would.
func ExampleMiddleware() {
	spans := tracetest.NewSpanRecorder()
	ins := telemetry.New(telemetry.WithTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))))

	get := writ.Func[string, string](func(_ context.Context, id string) (string, error) { return id, nil })
	q := writ.NewQuery("orders.Get", get, otelwrit.Middleware(ins))
	_, _ = q.Handle(context.Background(), "o-1")

	s := spans.Ended()[0]
	fmt.Println(s.Name(), s.Attributes()[1].Value.AsString())
	// Output: orders.Get query
}
