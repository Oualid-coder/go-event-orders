// Package payment implements the payment service: it charges each created
// order through a payment service provider (PSP) and publishes the outcome.
package payment

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
)

// ChargeRequest asks the PSP to collect a payment.
type ChargeRequest struct {
	// IdempotencyKey lets the PSP recognise a retried charge. The order ID
	// is used: an order is charged at most once even if the event is
	// redelivered after a crash between the PSP call and the database commit.
	IdempotencyKey uuid.UUID
	AmountCents    int64
	Currency       string
}

// ChargeResult is the business outcome of a charge.
type ChargeResult struct {
	Approved bool
	// Reason explains a refusal.
	Reason string
}

// PSP is a payment service provider. A returned error is a technical
// failure worth retrying; a refusal is a normal result with Approved false.
type PSP interface {
	Charge(ctx context.Context, req ChargeRequest) (ChargeResult, error)
}

// SimulatedPSP stands in for a real provider: it answers after a random
// latency and declines a configurable share of charges.
type SimulatedPSP struct {
	FailureRate float64 // probability in [0, 1] that a charge is declined
	MinLatency  time.Duration
	MaxLatency  time.Duration
}

// Charge implements PSP.
func (p SimulatedPSP) Charge(ctx context.Context, _ ChargeRequest) (ChargeResult, error) {
	timer := time.NewTimer(p.latency())
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ChargeResult{}, ctx.Err()
	case <-timer.C:
	}

	//nolint:gosec // simulation, not a security decision
	if rand.Float64() < p.FailureRate {
		return ChargeResult{Reason: "card_declined"}, nil
	}
	return ChargeResult{Approved: true}, nil
}

func (p SimulatedPSP) latency() time.Duration {
	if p.MaxLatency <= p.MinLatency {
		return p.MinLatency
	}
	//nolint:gosec // simulation, not a security decision
	return p.MinLatency + time.Duration(rand.Int64N(int64(p.MaxLatency-p.MinLatency)))
}
