package payment_test

import (
	"context"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/payment"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSimulatedPSPAlwaysApprovesAtZeroFailureRate(t *testing.T) {
	psp := payment.SimulatedPSP{FailureRate: 0}
	for range 50 {
		result, err := psp.Charge(t.Context(), payment.ChargeRequest{AmountCents: 499})
		require.NoError(t, err)
		assert.True(t, result.Approved)
	}
}

func TestSimulatedPSPAlwaysDeclinesAtFullFailureRate(t *testing.T) {
	psp := payment.SimulatedPSP{FailureRate: 1}
	for range 50 {
		result, err := psp.Charge(t.Context(), payment.ChargeRequest{AmountCents: 499})
		require.NoError(t, err)
		assert.False(t, result.Approved)
		assert.Equal(t, "card_declined", result.Reason)
	}
}

func TestSimulatedPSPWaitsForLatency(t *testing.T) {
	psp := payment.SimulatedPSP{MinLatency: 20 * time.Millisecond, MaxLatency: 30 * time.Millisecond}
	start := time.Now()
	_, err := psp.Charge(t.Context(), payment.ChargeRequest{})
	require.NoError(t, err)
	assert.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond)
}

func TestSimulatedPSPHonoursCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	psp := payment.SimulatedPSP{MinLatency: time.Hour, MaxLatency: time.Hour}
	_, err := psp.Charge(ctx, payment.ChargeRequest{})
	require.ErrorIs(t, err, context.Canceled)
}
