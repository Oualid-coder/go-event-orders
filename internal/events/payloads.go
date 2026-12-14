package events

import (
	"time"

	"github.com/google/uuid"
)

// OptionType is a paid option a user can buy for a listing.
type OptionType string

// Supported paid options.
const (
	OptionBoost  OptionType = "boost"  // listing is bumped to the top of results
	OptionUrgent OptionType = "urgent" // listing displays an "urgent" badge
)

// Valid reports whether o is a known option.
func (o OptionType) Valid() bool { return o == OptionBoost || o == OptionUrgent }

// OrderCreated is the payload of order.created.
type OrderCreated struct {
	ListingID   uuid.UUID  `json:"listing_id"`
	UserID      uuid.UUID  `json:"user_id"`
	OptionType  OptionType `json:"option_type"`
	AmountCents int64      `json:"amount_cents"`
	Currency    string     `json:"currency"`
}

// PaymentSucceeded is the payload of payment.succeeded. It carries the listing
// and option so that the activation service needs no synchronous call back to
// the order service (event-carried state transfer).
type PaymentSucceeded struct {
	PaymentID   uuid.UUID  `json:"payment_id"`
	ListingID   uuid.UUID  `json:"listing_id"`
	OptionType  OptionType `json:"option_type"`
	AmountCents int64      `json:"amount_cents"`
	Currency    string     `json:"currency"`
}

// PaymentFailed is the payload of payment.failed.
type PaymentFailed struct {
	PaymentID uuid.UUID `json:"payment_id"`
	Reason    string    `json:"reason"`
}

// OptionActivated is the payload of option.activated.
type OptionActivated struct {
	ListingID  uuid.UUID  `json:"listing_id"`
	OptionType OptionType `json:"option_type"`
	ExpiresAt  time.Time  `json:"expires_at"`
}
