package order

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/Oualid-coder/go-event-orders/internal/events"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

const (
	headerIdempotencyKey     = "Idempotency-Key"
	headerIdempotentReplayed = "Idempotent-Replayed"
	maxIdempotencyKeyLength  = 255
	maxBodyBytes             = 1 << 16
)

// API is the HTTP adapter of the order service.
type API struct {
	service *Service
	logger  *slog.Logger
}

// NewAPI returns the HTTP adapter.
func NewAPI(service *Service, logger *slog.Logger) *API {
	return &API{service: service, logger: logger}
}

// Routes returns the public routes. Each one opens a server span, which
// becomes the root of the trace followed across the three services.
func (a *API) Routes() http.Handler {
	r := chi.NewRouter()
	r.Method(http.MethodPost, "/orders", otelhttp.NewHandler(http.HandlerFunc(a.create), "POST /orders"))
	r.Method(http.MethodGet, "/orders/{id}", otelhttp.NewHandler(http.HandlerFunc(a.get), "GET /orders/{id}"))
	return r
}

type createBody struct {
	ListingID  string `json:"listing_id"`
	UserID     string `json:"user_id"`
	OptionType string `json:"option_type"`
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get(headerIdempotencyKey)
	if key == "" {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required")
		return
	}
	if len(key) > maxIdempotencyKeyLength {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is too long")
		return
	}

	var body createBody
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "request body must be a JSON object with listing_id, user_id and option_type")
		return
	}

	req := CreateRequest{IdempotencyKey: key, OptionType: events.OptionType(body.OptionType)}
	var err error
	if req.ListingID, err = uuid.Parse(body.ListingID); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "listing_id must be a UUID")
		return
	}
	if req.UserID, err = uuid.Parse(body.UserID); err != nil {
		writeError(w, http.StatusUnprocessableEntity, "user_id must be a UUID")
		return
	}
	if !req.OptionType.Valid() {
		writeError(w, http.StatusUnprocessableEntity, `option_type must be "boost" or "urgent"`)
		return
	}

	response, err := a.service.Create(r.Context(), req)
	switch {
	case errors.Is(err, ErrIdempotencyKeyReused):
		writeError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		a.logger.ErrorContext(r.Context(), "create order failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if response.Replayed {
		w.Header().Set(headerIdempotentReplayed, "true")
	}
	w.WriteHeader(response.Status)
	_, _ = w.Write(response.Body)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "order id must be a UUID")
		return
	}
	order, err := a.service.Get(r.Context(), id)
	switch {
	case errors.Is(err, ErrNotFound):
		writeError(w, http.StatusNotFound, "order not found")
		return
	case err != nil:
		a.logger.ErrorContext(r.Context(), "get order failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal error")
		return
	}
	writeJSON(w, http.StatusOK, order)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		status, body = http.StatusInternalServerError, []byte(`{"error":"internal error"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
