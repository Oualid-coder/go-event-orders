package payment

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/inbox"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/outbox"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Payment statuses stored in the payments table.
const (
	statusSucceeded = "succeeded"
	statusFailed    = "failed"
)

// Handler charges created orders.
type Handler struct {
	pool   *pgxpool.Pool
	psp    PSP
	logger *slog.Logger
}

// NewHandler returns a Handler charging through psp.
func NewHandler(pool *pgxpool.Pool, psp PSP, logger *slog.Logger) *Handler {
	return &Handler{pool: pool, psp: psp, logger: logger}
}

// Handle processes order.created: it charges the order, then records the
// payment and its outcome event in one transaction.
//
// The PSP call happens outside the transaction so that no database
// connection is held during a network call. A refusal is a business
// outcome, published as payment.failed; only technical errors are retried.
func (h *Handler) Handle(ctx context.Context, env events.Envelope) error {
	if env.EventType != events.TypeOrderCreated {
		return kafka.Permanent(fmt.Errorf("unexpected event type %q", env.EventType))
	}
	order, err := events.DecodePayload[events.OrderCreated](env)
	if err != nil {
		return err
	}

	// Skip the PSP entirely for a redelivered event. inbox.Process below
	// remains the authoritative check.
	seen, err := inbox.Seen(ctx, h.pool, env.EventID)
	if err != nil {
		return err
	}
	if seen {
		h.logger.InfoContext(ctx, "duplicate event ignored", "event_type", env.EventType)
		return nil
	}

	result, err := h.psp.Charge(ctx, ChargeRequest{
		IdempotencyKey: env.OrderID,
		AmountCents:    order.AmountCents,
		Currency:       order.Currency,
	})
	if err != nil {
		return fmt.Errorf("charge order: %w", err)
	}

	paymentID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate payment id: %w", err)
	}
	outcome, status, reason, err := h.outcome(env.OrderID, paymentID, order, result)
	if err != nil {
		return err
	}

	processed, err := inbox.Process(ctx, h.pool, env.EventID, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO payments (id, order_id, amount_cents, currency, status, failure_reason)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			paymentID, env.OrderID, order.AmountCents, order.Currency, status, reason)
		if err != nil {
			return fmt.Errorf("insert payment: %w", err)
		}
		return outbox.Insert(ctx, tx, outcome)
	})
	if err != nil {
		return err
	}
	if !processed {
		h.logger.InfoContext(ctx, "duplicate event ignored", "event_type", env.EventType)
		return nil
	}
	h.logger.InfoContext(ctx, "payment recorded", "payment_status", status, "payment_id", paymentID)
	return nil
}

// outcome builds the event describing the charge result.
func (h *Handler) outcome(orderID, paymentID uuid.UUID, order events.OrderCreated, result ChargeResult) (events.Envelope, string, *string, error) {
	if !result.Approved {
		env, err := events.New(events.TypePaymentFailed, orderID, events.PaymentFailed{
			PaymentID: paymentID,
			Reason:    result.Reason,
		})
		return env, statusFailed, &result.Reason, err
	}
	env, err := events.New(events.TypePaymentSucceeded, orderID, events.PaymentSucceeded{
		PaymentID:   paymentID,
		ListingID:   order.ListingID,
		OptionType:  order.OptionType,
		AmountCents: order.AmountCents,
		Currency:    order.Currency,
	})
	return env, statusSucceeded, nil, err
}
