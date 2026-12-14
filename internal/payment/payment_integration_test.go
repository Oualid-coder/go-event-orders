//go:build integration

package payment_test

import (
	"context"
	"errors"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/payment"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, false, func(i *testutil.Infra) { infra = i })
}

// scriptedPSP returns a fixed outcome and records the charges it receives.
type scriptedPSP struct {
	result  payment.ChargeResult
	err     error
	charges []payment.ChargeRequest
}

func (p *scriptedPSP) Charge(_ context.Context, req payment.ChargeRequest) (payment.ChargeResult, error) {
	p.charges = append(p.charges, req)
	return p.result, p.err
}

func orderCreated(t *testing.T) (events.Envelope, events.OrderCreated) {
	t.Helper()
	payload := events.OrderCreated{
		ListingID:   uuid.New(),
		UserID:      uuid.New(),
		OptionType:  events.OptionBoost,
		AmountCents: 499,
		Currency:    "EUR",
	}
	env, err := events.New(events.TypeOrderCreated, uuid.New(), payload)
	require.NoError(t, err)
	return env, payload
}

func outboxEvent(t *testing.T, pool *pgxpool.Pool) events.Envelope {
	t.Helper()
	var payload []byte
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT payload FROM outbox`).Scan(&payload))
	env, err := events.Decode(payload)
	require.NoError(t, err)
	return env
}

func TestApprovedChargePublishesPaymentSucceeded(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Payment())
	psp := &scriptedPSP{result: payment.ChargeResult{Approved: true}}
	handler := payment.NewHandler(pool, psp, testutil.Logger())
	env, order := orderCreated(t)

	require.NoError(t, handler.Handle(t.Context(), env))

	require.Len(t, psp.charges, 1)
	assert.Equal(t, env.OrderID, psp.charges[0].IdempotencyKey, "the PSP idempotency key is the order ID")
	assert.Equal(t, int64(499), psp.charges[0].AmountCents)
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM payments WHERE order_id = $1 AND status = 'succeeded'`, env.OrderID))

	published := outboxEvent(t, pool)
	assert.Equal(t, events.TypePaymentSucceeded, published.EventType)
	assert.Equal(t, env.OrderID, published.OrderID)
	payload, err := events.DecodePayload[events.PaymentSucceeded](published)
	require.NoError(t, err)
	assert.Equal(t, order.ListingID, payload.ListingID, "the listing travels with the event")
	assert.Equal(t, order.OptionType, payload.OptionType)
}

func TestDeclinedChargePublishesPaymentFailed(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Payment())
	psp := &scriptedPSP{result: payment.ChargeResult{Reason: "card_declined"}}
	handler := payment.NewHandler(pool, psp, testutil.Logger())
	env, _ := orderCreated(t)

	require.NoError(t, handler.Handle(t.Context(), env), "a refusal is a business outcome, not an error")

	assert.Equal(t, 1, testutil.Count(t, pool,
		`SELECT count(*) FROM payments WHERE order_id = $1 AND status = 'failed' AND failure_reason = 'card_declined'`, env.OrderID))
	published := outboxEvent(t, pool)
	assert.Equal(t, events.TypePaymentFailed, published.EventType)
	payload, err := events.DecodePayload[events.PaymentFailed](published)
	require.NoError(t, err)
	assert.Equal(t, "card_declined", payload.Reason)
}

func TestRedeliveredOrderIsChargedOnce(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Payment())
	psp := &scriptedPSP{result: payment.ChargeResult{Approved: true}}
	handler := payment.NewHandler(pool, psp, testutil.Logger())
	env, _ := orderCreated(t)

	for range 3 {
		require.NoError(t, handler.Handle(t.Context(), env))
	}

	assert.Len(t, psp.charges, 1, "the PSP must be called once")
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM payments`))
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM outbox`))
}

func TestPSPOutageIsRetryableAndWritesNothing(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Payment())
	psp := &scriptedPSP{err: errors.New("psp timeout")}
	handler := payment.NewHandler(pool, psp, testutil.Logger())
	env, _ := orderCreated(t)

	require.ErrorContains(t, handler.Handle(t.Context(), env), "psp timeout")
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM payments`))
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM outbox`))
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM processed_events`))

	// The outage ends: the retry goes through.
	psp.err, psp.result = nil, payment.ChargeResult{Approved: true}
	require.NoError(t, handler.Handle(t.Context(), env))
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM payments`))
}
