package httpserver_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/platform/httpserver"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
)

func get(t *testing.T, handler http.Handler, path string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, path, http.NoBody))
	return rec
}

func TestOpsEndpoints(t *testing.T) {
	registry := prometheus.NewRegistry()
	counter := prometheus.NewCounter(prometheus.CounterOpts{Name: "demo_total", Help: "demo"})
	registry.MustRegister(counter)
	counter.Inc()

	healthy := true
	mux := http.NewServeMux()
	httpserver.RegisterOps(mux, registry, map[string]httpserver.Check{
		"database": func(context.Context) error {
			if !healthy {
				return errors.New("down")
			}
			return nil
		},
	})

	assert.Equal(t, http.StatusOK, get(t, mux, "/healthz").Code)
	assert.Equal(t, http.StatusOK, get(t, mux, "/readyz").Code)
	assert.Contains(t, get(t, mux, "/metrics").Body.String(), "demo_total 1")

	healthy = false
	rec := get(t, mux, "/readyz")
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "database")
	assert.Equal(t, http.StatusOK, get(t, mux, "/healthz").Code, "liveness must not depend on dependencies")
}
