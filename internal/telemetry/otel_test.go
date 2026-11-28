package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInitNoopAndOTLP(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")

	shut, err := Init(context.Background(), "funnel", "v0.1.0")
	if err != nil {
		t.Fatalf("Init(noop) error = %v", err)
	}
	if err := shut(context.Background()); err != nil {
		t.Fatalf("noop shutdown error = %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", srv.URL)
	shut, err = Init(context.Background(), "funnel", "v0.1.0")
	if err != nil {
		t.Fatalf("Init(otlp) error = %v", err)
	}
	if err := shut(context.Background()); err != nil {
		t.Fatalf("otlp shutdown error = %v", err)
	}
}
