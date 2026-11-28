package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestInitOOTBPrometheusAndOTLP(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	shut, err := Init(context.Background(), "funnel", "v0.1.0")
	if err != nil {
		t.Fatalf("Init(ootb) error = %v", err)
	}
	defer func() { _ = shut(context.Background()) }()

	ctr, err := otel.Meter("funnel").Int64Counter("funnel.test.counter")
	if err != nil {
		t.Fatalf("Int64Counter error = %v", err)
	}
	ctr.Add(context.Background(), 1)

	rec := httptest.NewRecorder()
	MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/metrics status = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "funnel_test_counter_total") {
		t.Fatalf("/metrics body missing funnel_test_counter_total:\n%s", rec.Body.String())
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
	shutOTLP, err := Init(context.Background(), "funnel", "v0.1.0")
	if err != nil {
		t.Fatalf("Init(otlp) error = %v", err)
	}
	if err := shutOTLP(context.Background()); err != nil {
		t.Fatalf("otlp shutdown error = %v", err)
	}
}
