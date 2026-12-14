// Package order implements the order service: the HTTP API that takes
// orders for paid listing options, and the projection of payment and
// activation events onto the order status.
package order

import (
	"errors"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"

	"github.com/google/uuid"
)

// Status is the lifecycle state of an order.
//
//	pending ──► paid ──► activated
//	   └──────► failed
type Status string

// Order statuses.
const (
	StatusPending   Status = "pending"
	StatusPaid      Status = "paid"
	StatusActivated Status = "activated"
	StatusFailed    Status = "failed"
)

// Currency is the single currency supported by the platform.
const Currency = "EUR"

// Order is a purchase of a paid option for a listing. Its JSON form is the
// API representation.
type Order struct {
	ID            uuid.UUID         `json:"id"`
	ListingID     uuid.UUID         `json:"listing_id"`
	UserID        uuid.UUID         `json:"user_id"`
	OptionType    events.OptionType `json:"option_type"`
	AmountCents   int64             `json:"amount_cents"`
	Currency      string            `json:"currency"`
	Status        Status            `json:"status"`
	FailureReason *string           `json:"failure_reason,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

// Errors returned by the service.
var (
	ErrNotFound = errors.New("order not found")
	// ErrIdempotencyKeyReused is returned when an Idempotency-Key is
	// presented again with a different request body.
	ErrIdempotencyKeyReused = errors.New("idempotency key already used with a different request")
)

// priceCents is the catalogue of paid options.
var priceCents = map[events.OptionType]int64{
	events.OptionBoost:  499,
	events.OptionUrgent: 299,
}
