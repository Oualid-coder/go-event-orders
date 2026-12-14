//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/outbox"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, false, func(i *testutil.Infra) { infra = i })
}

// recordingPublisher stands in for Kafka. It fails while failing is set.
type recordingPublisher struct {
	mu        sync.Mutex
	failing   bool
	published []kafka.Message
}

func (p *recordingPublisher) Publish(_ context.Context, msg kafka.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failing {
		return errors.New("broker unavailable")
	}
	p.published = append(p.published, msg)
	return nil
}

func (p *recordingPublisher) setFailing(failing bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failing = failing
}

func (p *recordingPublisher) messages() []kafka.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]kafka.Message(nil), p.published...)
}

func insertEvents(t *testing.T, pool *pgxpool.Pool, n int) []events.Envelope {
	t.Helper()
	inserted := make([]events.Envelope, 0, n)
	for range n {
		env, err := events.New(events.TypeOrderCreated, uuid.New(), events.OrderCreated{OptionType: events.OptionBoost})
		require.NoError(t, err)
		require.NoError(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
			return outbox.Insert(t.Context(), tx, env)
		}))
		inserted = append(inserted, env)
	}
	return inserted
}

func newRelay(pool *pgxpool.Pool, publisher kafka.Publisher, batchSize int) (*outbox.Relay, *metrics.Metrics) {
	m := metrics.New()
	return outbox.NewRelay(pool, publisher, 10*time.Millisecond, batchSize, testutil.Logger(), m), m
}

func TestRelayPublishesPendingEventsInInsertionOrder(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Order())
	inserted := insertEvents(t, pool, 5)
	publisher := &recordingPublisher{}
	relay, m := newRelay(pool, publisher, 100)

	published, err := relay.Flush(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 5, published)

	messages := publisher.messages()
	require.Len(t, messages, 5)
	for i, msg := range messages {
		env, err := events.Decode(msg.Value)
		require.NoError(t, err)
		assert.Equal(t, inserted[i].EventID, env.EventID, "events are relayed in insertion order")
		assert.Equal(t, "order.created", msg.Topic)
		assert.Equal(t, inserted[i].OrderID.String(), msg.Key, "the partition key is the order ID")
	}
	assert.Zero(t, testutil.Count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`))
	assert.Zero(t, promtest.ToFloat64(m.OutboxPending))
	assert.InDelta(t, 5, promtest.ToFloat64(m.OutboxPublished), 0)

	// Nothing left: a second pass publishes nothing.
	published, err = relay.Flush(t.Context())
	require.NoError(t, err)
	assert.Zero(t, published)
	assert.Len(t, publisher.messages(), 5)
}

func TestRelayRolledBackTransactionPublishesNothing(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Order())
	publisher := &recordingPublisher{}
	relay, _ := newRelay(pool, publisher, 100)

	env, err := events.New(events.TypeOrderCreated, uuid.New(), events.OrderCreated{})
	require.NoError(t, err)
	businessFailure := errors.New("business change failed")
	err = pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if err := outbox.Insert(t.Context(), tx, env); err != nil {
			return err
		}
		return businessFailure
	})
	require.ErrorIs(t, err, businessFailure)

	published, err := relay.Flush(t.Context())
	require.NoError(t, err)
	assert.Zero(t, published, "an event whose transaction was rolled back never exists")
}

func TestRelayKeepsEventsPendingWhileBrokerIsDown(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Order())
	insertEvents(t, pool, 3)
	publisher := &recordingPublisher{}
	publisher.setFailing(true)
	relay, m := newRelay(pool, publisher, 100)

	published, err := relay.Flush(t.Context())
	require.ErrorContains(t, err, "broker unavailable")
	assert.Zero(t, published)
	assert.Equal(t, 3, testutil.Count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`), "nothing is lost")
	assert.Equal(t, 1, testutil.Count(t, pool,
		`SELECT count(*) FROM outbox WHERE attempts = 1 AND last_error LIKE '%broker unavailable%'`),
		"the pass stops at the first failure to preserve order")
	assert.InDelta(t, 3, promtest.ToFloat64(m.OutboxPending), 0)
	assert.InDelta(t, 1, promtest.ToFloat64(m.OutboxPublishFailures), 0)

	publisher.setFailing(false)
	published, err = relay.Flush(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 3, published)
	assert.Zero(t, promtest.ToFloat64(m.OutboxPending))
}

func TestRelayHonoursBatchSize(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Order())
	insertEvents(t, pool, 5)
	relay, _ := newRelay(pool, &recordingPublisher{}, 2)

	published, err := relay.Flush(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, published)
	assert.Equal(t, 3, testutil.Count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`))
}

// Several replicas of a service run a relay each. The advisory lock keeps a
// single one active at a time: every event is published once, in order.
func TestConcurrentRelaysPublishEachEventOnceInOrder(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Order())
	inserted := insertEvents(t, pool, 60)
	publisher := &recordingPublisher{}

	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for range 3 {
		relay, _ := newRelay(pool, publisher, 7)
		wg.Go(func() { assert.NoError(t, relay.Run(ctx)) })
	}
	require.Eventually(t, func() bool {
		return testutil.Count(t, pool, `SELECT count(*) FROM outbox WHERE published_at IS NULL`) == 0
	}, 30*time.Second, 20*time.Millisecond)
	cancel()
	wg.Wait()

	messages := publisher.messages()
	require.Len(t, messages, len(inserted), "no duplicate, no loss")
	for i, msg := range messages {
		env, err := events.Decode(msg.Value)
		require.NoError(t, err)
		assert.Equal(t, inserted[i].EventID, env.EventID)
	}
}
