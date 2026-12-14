//go:build integration

package activation_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/activation"
	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, true, func(i *testutil.Infra) { infra = i })
}

func paymentSucceeded(t *testing.T, option events.OptionType) (events.Envelope, events.PaymentSucceeded) {
	t.Helper()
	payload := events.PaymentSucceeded{
		PaymentID:   uuid.New(),
		ListingID:   uuid.New(),
		OptionType:  option,
		AmountCents: 499,
		Currency:    "EUR",
	}
	env, err := events.New(events.TypePaymentSucceeded, uuid.New(), payload)
	require.NoError(t, err)
	return env, payload
}

// Proof: the same message delivered three times through Kafka activates the
// option exactly once.
func TestSameMessageReplayedThreeTimesActivatesOnce(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	topic := events.TypePaymentSucceeded.Topic()
	require.NoError(t, kafka.EnsureTopics(t.Context(), infra.Brokers, 3, topic, events.DLQTopic(topic)))

	producer, err := kafka.NewProducer(infra.Brokers, "test")
	require.NoError(t, err)
	defer producer.Close()

	env, payload := paymentSucceeded(t, events.OptionBoost)
	value, err := json.Marshal(env)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, producer.Publish(t.Context(), kafka.Message{Topic: topic, Key: env.OrderID.String(), Value: value}))
	}

	m := metrics.New()
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:     infra.Brokers,
		Group:       "activation-" + uuid.NewString(),
		Topics:      []string{topic},
		MaxAttempts: 3,
		Backoff:     kafka.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
	}, activation.NewHandler(pool, testutil.Logger()).Handle, producer, testutil.Logger(), m)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()

	// Wait until the three deliveries have been consumed and acknowledged.
	require.Eventually(t, func() bool {
		return promtest.ToFloat64(m.EventsProcessed.WithLabelValues(topic, metrics.OutcomeProcessed)) >= 3
	}, 30*time.Second, 50*time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM listing_options WHERE order_id = $1`, env.OrderID),
		"exactly one activation")
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM outbox`), "exactly one option.activated event")
	assert.Equal(t, 1, testutil.Count(t, pool, `SELECT count(*) FROM processed_events WHERE event_id = $1`, env.EventID))
	assert.Zero(t, promtest.ToFloat64(m.DeadLettered.WithLabelValues(topic)))

	var (
		listingID            uuid.UUID
		activatedAt, expires time.Time
	)
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT listing_id, activated_at, expires_at FROM listing_options WHERE order_id = $1`, env.OrderID).
		Scan(&listingID, &activatedAt, &expires))
	assert.Equal(t, payload.ListingID, listingID)
	assert.Equal(t, 7*24*time.Hour, expires.Sub(activatedAt), "a boost lasts seven days")
}

func TestActivationPublishesOptionActivated(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	handler := activation.NewHandler(pool, testutil.Logger())
	env, payload := paymentSucceeded(t, events.OptionUrgent)

	require.NoError(t, handler.Handle(t.Context(), env))

	var raw []byte
	require.NoError(t, pool.QueryRow(t.Context(), `SELECT payload FROM outbox`).Scan(&raw))
	published, err := events.Decode(raw)
	require.NoError(t, err)
	assert.Equal(t, events.TypeOptionActivated, published.EventType)
	assert.Equal(t, env.OrderID, published.OrderID)
	activated, err := events.DecodePayload[events.OptionActivated](published)
	require.NoError(t, err)
	assert.Equal(t, payload.ListingID, activated.ListingID)
	assert.WithinDuration(t, time.Now().Add(30*24*time.Hour), activated.ExpiresAt, time.Minute, "urgent lasts thirty days")
}

func TestUnknownOptionIsRejectedWithoutSideEffect(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	handler := activation.NewHandler(pool, testutil.Logger())
	env, _ := paymentSucceeded(t, events.OptionType("gold"))

	require.ErrorContains(t, handler.Handle(t.Context(), env), "unknown option type")
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM listing_options`))
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM processed_events`))
}
