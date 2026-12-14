// Package activation implements the activation service: once an order is
// paid, it switches the purchased option on for the listing.
package activation

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/inbox"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/outbox"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// durations is how long each option stays active once bought.
var durations = map[events.OptionType]time.Duration{
	events.OptionBoost:  7 * 24 * time.Hour,
	events.OptionUrgent: 30 * 24 * time.Hour,
}

// Handler activates paid options.
type Handler struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
	now    func() time.Time
}

// NewHandler returns a Handler backed by pool.
func NewHandler(pool *pgxpool.Pool, logger *slog.Logger) *Handler {
	return &Handler{pool: pool, logger: logger, now: time.Now}
}

// Handle processes payment.succeeded. The inbox row, the activated option
// and the option.activated event are committed together: replaying the
// message any number of times activates the option exactly once.
func (h *Handler) Handle(ctx context.Context, env events.Envelope) error {
	if env.EventType != events.TypePaymentSucceeded {
		return kafka.Permanent(fmt.Errorf("unexpected event type %q", env.EventType))
	}
	payment, err := events.DecodePayload[events.PaymentSucceeded](env)
	if err != nil {
		return err
	}
	duration, ok := durations[payment.OptionType]
	if !ok {
		return kafka.Permanent(fmt.Errorf("unknown option type %q", payment.OptionType))
	}

	activatedAt := h.now().UTC().Truncate(time.Microsecond)
	expiresAt := activatedAt.Add(duration)
	activationID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("generate activation id: %w", err)
	}
	activated, err := events.New(events.TypeOptionActivated, env.OrderID, events.OptionActivated{
		ListingID:  payment.ListingID,
		OptionType: payment.OptionType,
		ExpiresAt:  expiresAt,
	})
	if err != nil {
		return err
	}

	processed, err := inbox.Process(ctx, h.pool, env.EventID, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO listing_options (id, order_id, listing_id, option_type, activated_at, expires_at)
			 VALUES ($1, $2, $3, $4, $5, $6)`,
			activationID, env.OrderID, payment.ListingID, payment.OptionType, activatedAt, expiresAt)
		if err != nil {
			return fmt.Errorf("insert listing option: %w", err)
		}
		return outbox.Insert(ctx, tx, activated)
	})
	if err != nil {
		return err
	}
	if !processed {
		h.logger.InfoContext(ctx, "duplicate event ignored", "event_type", env.EventType)
		return nil
	}
	h.logger.InfoContext(ctx, "option activated",
		"listing_id", payment.ListingID, "option_type", payment.OptionType, "expires_at", expiresAt)
	return nil
}
