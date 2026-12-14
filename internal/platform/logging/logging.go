// Package logging builds the structured JSON logger used by every service.
//
// Correlation identifiers (order_id, event_id, trace_id) travel in the
// context and are appended to each record by the handler, so call sites only
// need to use the *Context logging methods to get fully correlated lines.
package logging

import (
	"context"
	"io"
	"log/slog"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
)

type ctxKey struct{}

type correlation struct {
	orderID uuid.UUID
	eventID uuid.UUID
}

// WithOrder returns a context whose log lines carry order_id.
func WithOrder(ctx context.Context, orderID uuid.UUID) context.Context {
	c, _ := ctx.Value(ctxKey{}).(correlation)
	c.orderID = orderID
	return context.WithValue(ctx, ctxKey{}, c)
}

// WithEvent returns a context whose log lines carry order_id and event_id.
func WithEvent(ctx context.Context, orderID, eventID uuid.UUID) context.Context {
	return context.WithValue(ctx, ctxKey{}, correlation{orderID: orderID, eventID: eventID})
}

// New returns a JSON logger writing to w, tagged with the service name.
func New(w io.Writer, level slog.Level, service string) *slog.Logger {
	base := slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})
	return slog.New(&contextHandler{Handler: base}).With("service", service)
}

// contextHandler decorates records with the correlation identifiers found in
// the context.
type contextHandler struct {
	slog.Handler
}

func (h *contextHandler) Handle(ctx context.Context, record slog.Record) error {
	if c, ok := ctx.Value(ctxKey{}).(correlation); ok {
		if c.orderID != uuid.Nil {
			record.AddAttrs(slog.String("order_id", c.orderID.String()))
		}
		if c.eventID != uuid.Nil {
			record.AddAttrs(slog.String("event_id", c.eventID.String()))
		}
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		record.AddAttrs(slog.String("trace_id", sc.TraceID().String()))
	}
	return h.Handler.Handle(ctx, record)
}

func (h *contextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h *contextHandler) WithGroup(name string) slog.Handler {
	return &contextHandler{Handler: h.Handler.WithGroup(name)}
}
