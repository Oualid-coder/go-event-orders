package order_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/order"

	"github.com/stretchr/testify/assert"
)

// Validation happens before any database access, so these tests run the
// real router with no database behind it.
func TestCreateOrderValidation(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	routes := order.NewAPI(order.NewService(nil, logger), logger).Routes()

	const validBody = `{"listing_id":"7b0d1f0e-3c1a-4f6e-9a57-1f1f0a3b2c4d","user_id":"0d9a7c56-1b2e-4d3f-8a9b-5c6d7e8f9a0b","option_type":"boost"}`

	tests := []struct {
		name       string
		key        string
		body       string
		wantStatus int
		wantError  string
	}{
		{"missing idempotency key", "", validBody, http.StatusBadRequest, "Idempotency-Key header is required"},
		{"idempotency key too long", strings.Repeat("k", 256), validBody, http.StatusBadRequest, "too long"},
		{"malformed json", "k1", `{`, http.StatusBadRequest, "JSON object"},
		{"unknown field", "k1", `{"listing_id":"x","price":1}`, http.StatusBadRequest, "JSON object"},
		{"invalid listing id", "k1", `{"listing_id":"42","user_id":"0d9a7c56-1b2e-4d3f-8a9b-5c6d7e8f9a0b","option_type":"boost"}`, http.StatusUnprocessableEntity, "listing_id"},
		{"invalid user id", "k1", `{"listing_id":"7b0d1f0e-3c1a-4f6e-9a57-1f1f0a3b2c4d","user_id":"","option_type":"boost"}`, http.StatusUnprocessableEntity, "user_id"},
		{"unknown option", "k1", `{"listing_id":"7b0d1f0e-3c1a-4f6e-9a57-1f1f0a3b2c4d","user_id":"0d9a7c56-1b2e-4d3f-8a9b-5c6d7e8f9a0b","option_type":"gold"}`, http.StatusUnprocessableEntity, "option_type"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/orders", strings.NewReader(tt.body))
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			rec := httptest.NewRecorder()

			routes.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
			assert.Contains(t, rec.Body.String(), tt.wantError)
			assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))
		})
	}
}

func TestGetOrderRejectsInvalidID(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	routes := order.NewAPI(order.NewService(nil, logger), logger).Routes()

	rec := httptest.NewRecorder()
	routes.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/orders/not-a-uuid", http.NoBody))

	assert.Equal(t, http.StatusBadRequest, rec.Code)
}
