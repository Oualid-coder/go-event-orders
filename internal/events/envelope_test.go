package events_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewEnvelopeRoundTrip(t *testing.T) {
	orderID := uuid.New()
	payload := events.OrderCreated{
		ListingID:   uuid.New(),
		UserID:      uuid.New(),
		OptionType:  events.OptionBoost,
		AmountCents: 499,
		Currency:    "EUR",
	}

	env, err := events.New(events.TypeOrderCreated, orderID, payload)
	require.NoError(t, err)

	raw, err := json.Marshal(env)
	require.NoError(t, err)

	decoded, err := events.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, env.EventID, decoded.EventID)
	assert.Equal(t, events.TypeOrderCreated, decoded.EventType)
	assert.Equal(t, orderID, decoded.OrderID)
	assert.Equal(t, events.CurrentVersion, decoded.Version)
	assert.True(t, env.OccurredAt.Equal(decoded.OccurredAt))

	got, err := events.DecodePayload[events.OrderCreated](decoded)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

func TestNewEnvelopeGeneratesUniqueIDs(t *testing.T) {
	a, err := events.New(events.TypePaymentFailed, uuid.New(), events.PaymentFailed{})
	require.NoError(t, err)
	b, err := events.New(events.TypePaymentFailed, uuid.New(), events.PaymentFailed{})
	require.NoError(t, err)
	assert.NotEqual(t, a.EventID, b.EventID)
}

func TestDecodeRejectsInvalidEnvelopes(t *testing.T) {
	valid := events.Envelope{
		EventID:    uuid.New(),
		EventType:  events.TypeOrderCreated,
		OccurredAt: time.Now(),
		OrderID:    uuid.New(),
		Version:    events.CurrentVersion,
		Payload:    json.RawMessage(`{}`),
	}

	tests := []struct {
		name   string
		mutate func(*events.Envelope)
	}{
		{"missing event id", func(e *events.Envelope) { e.EventID = uuid.Nil }},
		{"missing order id", func(e *events.Envelope) { e.OrderID = uuid.Nil }},
		{"missing type", func(e *events.Envelope) { e.EventType = "" }},
		{"missing timestamp", func(e *events.Envelope) { e.OccurredAt = time.Time{} }},
		{"unknown version", func(e *events.Envelope) { e.Version = 99 }},
		{"missing payload", func(e *events.Envelope) { e.Payload = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := valid
			tt.mutate(&env)
			raw, err := json.Marshal(env)
			require.NoError(t, err)

			_, err = events.Decode(raw)
			assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
		})
	}

	t.Run("not json", func(t *testing.T) {
		_, err := events.Decode([]byte("not-json"))
		assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
	})
}

func TestDecodePayloadMismatch(t *testing.T) {
	env := events.Envelope{Payload: json.RawMessage(`{"listing_id": 42}`)}
	_, err := events.DecodePayload[events.OrderCreated](env)
	assert.ErrorIs(t, err, events.ErrInvalidEnvelope)
}

func TestTopics(t *testing.T) {
	assert.Equal(t, "order.created", events.TypeOrderCreated.Topic())
	assert.Equal(t, "order.created.dlq", events.DLQTopic(events.TypeOrderCreated.Topic()))
	assert.Len(t, events.AllTopics(), 4)
	assert.True(t, events.OptionBoost.Valid())
	assert.False(t, events.OptionType("gold").Valid())
}
