package order

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/inbox"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/outbox"
	"github.com/Oualid-coder/go-event-orders/internal/platform/logging"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Service holds the order use cases.
type Service struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

// NewService returns a Service backed by pool.
func NewService(pool *pgxpool.Pool, logger *slog.Logger) *Service {
	return &Service{pool: pool, logger: logger}
}

// CreateRequest is a validated order request.
type CreateRequest struct {
	IdempotencyKey string
	ListingID      uuid.UUID
	UserID         uuid.UUID
	OptionType     events.OptionType
}

// hash fingerprints the request so that a key reused with another body is
// detected instead of silently returning an unrelated order.
func (r CreateRequest) hash() string {
	sum := sha256.Sum256([]byte(r.ListingID.String() + "|" + r.UserID.String() + "|" + string(r.OptionType)))
	return hex.EncodeToString(sum[:])
}

// Response is an HTTP response as stored for an idempotency key.
type Response struct {
	Status int
	Body   []byte
	// Replayed is true when the response comes from a previous request
	// carrying the same idempotency key.
	Replayed bool
}

// Create registers an order and its order.created event atomically.
//
// One transaction writes the idempotency key (with the response to replay),
// the order and the outbox event. A retry carrying the same key therefore
// either finds everything or nothing: it can never create a second order
// nor publish a second event.
func (s *Service) Create(ctx context.Context, req CreateRequest) (Response, error) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	orderID, err := uuid.NewV7()
	if err != nil {
		return Response{}, fmt.Errorf("generate order id: %w", err)
	}
	order := Order{
		ID:          orderID,
		ListingID:   req.ListingID,
		UserID:      req.UserID,
		OptionType:  req.OptionType,
		AmountCents: priceCents[req.OptionType],
		Currency:    Currency,
		Status:      StatusPending,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	body, err := json.Marshal(order)
	if err != nil {
		return Response{}, fmt.Errorf("marshal order: %w", err)
	}
	event, err := events.New(events.TypeOrderCreated, order.ID, events.OrderCreated{
		ListingID:   order.ListingID,
		UserID:      order.UserID,
		OptionType:  order.OptionType,
		AmountCents: order.AmountCents,
		Currency:    order.Currency,
	})
	if err != nil {
		return Response{}, err
	}

	created := false
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Claim the key first. A concurrent request with the same key
		// blocks here until this transaction ends, then sees the conflict.
		tag, err := tx.Exec(ctx,
			`INSERT INTO idempotency_keys (key, request_hash, order_id, response_status, response_body)
			 VALUES ($1, $2, $3, $4, $5)
			 ON CONFLICT (key) DO NOTHING`,
			req.IdempotencyKey, req.hash(), order.ID, http.StatusCreated, string(body))
		if err != nil {
			return fmt.Errorf("claim idempotency key: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil
		}
		created = true

		_, err = tx.Exec(ctx,
			`INSERT INTO orders (id, listing_id, user_id, option_type, amount_cents, currency, status, created_at, updated_at)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
			order.ID, order.ListingID, order.UserID, order.OptionType, order.AmountCents,
			order.Currency, order.Status, order.CreatedAt, order.UpdatedAt)
		if err != nil {
			return fmt.Errorf("insert order: %w", err)
		}
		return outbox.Insert(ctx, tx, event)
	})
	if err != nil {
		return Response{}, err
	}

	if created {
		s.logger.InfoContext(logging.WithEvent(ctx, order.ID, event.EventID), "order created",
			"option_type", order.OptionType, "listing_id", order.ListingID)
		return Response{Status: http.StatusCreated, Body: body}, nil
	}
	return s.replay(ctx, req)
}

// replay returns the response stored for an already used idempotency key.
func (s *Service) replay(ctx context.Context, req CreateRequest) (Response, error) {
	var (
		hash     string
		orderID  uuid.UUID
		response Response
		body     string
	)
	err := s.pool.QueryRow(ctx,
		`SELECT request_hash, order_id, response_status, response_body FROM idempotency_keys WHERE key = $1`,
		req.IdempotencyKey).Scan(&hash, &orderID, &response.Status, &body)
	if err != nil {
		return Response{}, fmt.Errorf("load idempotent response: %w", err)
	}
	if hash != req.hash() {
		return Response{}, ErrIdempotencyKeyReused
	}
	s.logger.InfoContext(logging.WithOrder(ctx, orderID), "idempotent request replayed")
	response.Body = []byte(body)
	response.Replayed = true
	return response, nil
}

// Get returns an order by ID.
func (s *Service) Get(ctx context.Context, id uuid.UUID) (Order, error) {
	var o Order
	err := s.pool.QueryRow(ctx,
		`SELECT id, listing_id, user_id, option_type, amount_cents, currency, status, failure_reason, created_at, updated_at
		   FROM orders WHERE id = $1`, id).
		Scan(&o.ID, &o.ListingID, &o.UserID, &o.OptionType, &o.AmountCents, &o.Currency,
			&o.Status, &o.FailureReason, &o.CreatedAt, &o.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, ErrNotFound
	}
	if err != nil {
		return Order{}, fmt.Errorf("select order %s: %w", id, err)
	}
	return o, nil
}

// transition describes the status change an event triggers.
type transition struct {
	to Status
	// from lists the statuses the order may be in. Topics are independent,
	// so option.activated can be consumed before payment.succeeded: the
	// rules below only ever move an order forward.
	from   []Status
	reason *string
}

// HandleEvent projects a payment or activation event onto the order status.
// It is idempotent (inbox) and tolerant to out-of-order delivery.
func (s *Service) HandleEvent(ctx context.Context, env events.Envelope) error {
	var t transition
	switch env.EventType {
	case events.TypePaymentSucceeded:
		t = transition{to: StatusPaid, from: []Status{StatusPending}}
	case events.TypePaymentFailed:
		payload, err := events.DecodePayload[events.PaymentFailed](env)
		if err != nil {
			return err
		}
		t = transition{to: StatusFailed, from: []Status{StatusPending}, reason: &payload.Reason}
	case events.TypeOptionActivated:
		t = transition{to: StatusActivated, from: []Status{StatusPending, StatusPaid}}
	case events.TypeOrderCreated:
		fallthrough
	default:
		return kafka.Permanent(fmt.Errorf("unexpected event type %q", env.EventType))
	}

	var updated bool
	processed, err := inbox.Process(ctx, s.pool, env.EventID, func(ctx context.Context, tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE orders SET status = $2, failure_reason = $3, updated_at = now()
			  WHERE id = $1 AND status = ANY($4)`,
			env.OrderID, t.to, t.reason, t.from)
		if err != nil {
			return fmt.Errorf("update order status: %w", err)
		}
		updated = tag.RowsAffected() == 1
		return nil
	})
	if err != nil {
		return err
	}

	switch {
	case !processed:
		s.logger.InfoContext(ctx, "duplicate event ignored", "event_type", env.EventType)
	case !updated:
		s.logger.WarnContext(ctx, "event did not change order status", "event_type", env.EventType, "target_status", t.to)
	default:
		s.logger.InfoContext(ctx, "order status updated", "status", t.to)
	}
	return nil
}
