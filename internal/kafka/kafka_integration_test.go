//go:build integration

package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"

	"github.com/google/uuid"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, true, func(i *testutil.Infra) { infra = i })
}

// recorder is a handler that fails while broken is set and records the
// events it handled successfully.
type recorder struct {
	broken   atomic.Bool
	attempts atomic.Int32

	mu      sync.Mutex
	handled []uuid.UUID
}

func (r *recorder) handle(_ context.Context, env events.Envelope) error {
	r.attempts.Add(1)
	if r.broken.Load() {
		return errors.New("downstream dependency unavailable")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.handled = append(r.handled, env.EventID)
	return nil
}

func (r *recorder) handledCount(id uuid.UUID) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, handled := range r.handled {
		if handled == id {
			n++
		}
	}
	return n
}

type consumerUnderTest struct {
	metrics *metrics.Metrics
	stop    func()
}

func startConsumer(t *testing.T, group, topic string, maxAttempts int, handler kafka.Handler) consumerUnderTest {
	t.Helper()
	producer, err := kafka.NewProducer(infra.Brokers, "test-dlq")
	require.NoError(t, err)

	m := metrics.New()
	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:     infra.Brokers,
		Group:       group,
		Topics:      []string{topic},
		MaxAttempts: maxAttempts,
		Backoff:     kafka.Backoff{Base: 5 * time.Millisecond, Max: 20 * time.Millisecond},
	}, handler, producer, testutil.Logger(), m)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()

	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			assert.NoError(t, <-done)
			producer.Close()
		})
	}
	t.Cleanup(stop)
	return consumerUnderTest{metrics: m, stop: stop}
}

func publishEvent(t *testing.T, topic string) events.Envelope {
	t.Helper()
	env, err := events.New(events.Type(topic), uuid.New(), map[string]string{"hello": "world"})
	require.NoError(t, err)
	value, err := json.Marshal(env)
	require.NoError(t, err)

	producer, err := kafka.NewProducer(infra.Brokers, "test")
	require.NoError(t, err)
	defer producer.Close()
	require.NoError(t, producer.Publish(t.Context(), kafka.Message{
		Topic:   topic,
		Key:     env.OrderID.String(),
		Value:   value,
		Headers: map[string]string{"custom": "kept"},
	}))
	return env
}

func uniqueTopic(t *testing.T) string {
	t.Helper()
	topic := "test." + uuid.NewString()
	require.NoError(t, kafka.EnsureTopics(t.Context(), infra.Brokers, 3, topic, events.DLQTopic(topic)))
	return topic
}

// Proof: a poison message goes to the dead-letter topic after N attempts,
// then replay-dlq reinjects it and it is processed.
func TestPoisonMessageIsDeadLetteredThenReplayed(t *testing.T) {
	const maxAttempts = 3
	topic := uniqueTopic(t)
	group := "group-" + uuid.NewString()

	handler := &recorder{}
	handler.broken.Store(true)
	consumer := startConsumer(t, group, topic, maxAttempts, handler.handle)

	poison := publishEvent(t, topic)

	// 1. After N failed attempts the message lands in <topic>.dlq.
	dead := testutil.ReadTopic(t, infra.Brokers, events.DLQTopic(topic), 1, 30*time.Second,
		func(*kgo.Record) bool { return true })
	require.Len(t, dead, 1, "the message must be dead-lettered")
	assert.Equal(t, int32(maxAttempts), handler.attempts.Load(), "exactly N attempts before giving up")
	assert.Equal(t, poison.OrderID.String(), string(dead[0].Key))
	assert.Equal(t, topic, testutil.Header(dead[0], kafka.HeaderDLQOriginalTopic))
	assert.Equal(t, "3", testutil.Header(dead[0], kafka.HeaderDLQAttempts))
	assert.Equal(t, group, testutil.Header(dead[0], kafka.HeaderDLQConsumerGroup))
	assert.Equal(t, "downstream dependency unavailable", testutil.Header(dead[0], kafka.HeaderDLQError))
	assert.Equal(t, "kept", testutil.Header(dead[0], "custom"))

	// 2. The poison message does not block the partition: the consumer
	// committed past it and keeps processing.
	handler.broken.Store(false)
	next := publishEvent(t, topic)
	require.Eventually(t, func() bool { return handler.handledCount(next.EventID) == 1 }, 30*time.Second, 20*time.Millisecond)
	assert.Zero(t, handler.handledCount(poison.EventID))
	assert.InDelta(t, 1, promtest.ToFloat64(consumer.metrics.DeadLettered.WithLabelValues(topic)), 0)

	// 3. The cause is fixed: replay-dlq puts the message back on its topic
	// and it is processed.
	replayed, err := kafka.ReplayDLQ(t.Context(), infra.Brokers, topic, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, replayed)
	require.Eventually(t, func() bool { return handler.handledCount(poison.EventID) == 1 }, 30*time.Second, 20*time.Millisecond)

	// 4. Replay progress is recorded: a second run replays nothing.
	replayed, err = kafka.ReplayDLQ(t.Context(), infra.Brokers, topic, 0)
	require.NoError(t, err)
	assert.Zero(t, replayed)
}

func TestReplayHonoursLimit(t *testing.T) {
	topic := uniqueTopic(t)
	handler := &recorder{}
	handler.broken.Store(true)
	startConsumer(t, "group-"+uuid.NewString(), topic, 1, handler.handle)

	for range 3 {
		publishEvent(t, topic)
	}
	dead := testutil.ReadTopic(t, infra.Brokers, events.DLQTopic(topic), 3, 30*time.Second,
		func(*kgo.Record) bool { return true })
	require.Len(t, dead, 3)
	handler.broken.Store(false)

	first, err := kafka.ReplayDLQ(t.Context(), infra.Brokers, topic, 2)
	require.NoError(t, err)
	assert.Equal(t, 2, first)

	rest, err := kafka.ReplayDLQ(t.Context(), infra.Brokers, topic, 0)
	require.NoError(t, err)
	assert.Equal(t, 1, rest, "the second run resumes where the first one stopped")
}

// Offsets are committed after processing: a restarted consumer resumes
// after the last processed message, it does not start over.
func TestRestartedConsumerResumesAfterCommittedOffset(t *testing.T) {
	topic := uniqueTopic(t)
	group := "group-" + uuid.NewString()
	handler := &recorder{}

	first := startConsumer(t, group, topic, 3, handler.handle)
	before := publishEvent(t, topic)
	require.Eventually(t, func() bool { return handler.handledCount(before.EventID) == 1 }, 30*time.Second, 20*time.Millisecond)
	first.stop() // graceful shutdown commits the processed offset

	after := publishEvent(t, topic) // published while the consumer is down
	startConsumer(t, group, topic, 3, handler.handle)

	require.Eventually(t, func() bool { return handler.handledCount(after.EventID) == 1 }, 30*time.Second, 20*time.Millisecond)
	assert.Equal(t, 1, handler.handledCount(before.EventID), "the committed message is not redelivered")
}

// Same key, same partition: the events of an order are consumed in the
// order they were produced.
func TestEventsSharingAKeyAreConsumedInOrder(t *testing.T) {
	topic := uniqueTopic(t)
	orderID := uuid.New()

	producer, err := kafka.NewProducer(infra.Brokers, "test")
	require.NoError(t, err)
	defer producer.Close()

	const total = 30
	want := make([]uuid.UUID, 0, total)
	for range total {
		env, err := events.New(events.Type(topic), orderID, map[string]string{})
		require.NoError(t, err)
		value, err := json.Marshal(env)
		require.NoError(t, err)
		require.NoError(t, producer.Publish(t.Context(), kafka.Message{Topic: topic, Key: orderID.String(), Value: value}))
		want = append(want, env.EventID)
	}

	var (
		mu  sync.Mutex
		got []uuid.UUID
	)
	startConsumer(t, "group-"+uuid.NewString(), topic, 3, func(_ context.Context, env events.Envelope) error {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, env.EventID)
		return nil
	})

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == total
	}, 30*time.Second, 20*time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, want, got)

	records := testutil.ReadTopic(t, infra.Brokers, topic, total, 30*time.Second, func(*kgo.Record) bool { return true })
	require.Len(t, records, total)
	for _, record := range records {
		assert.Equal(t, records[0].Partition, record.Partition, "one key, one partition")
	}
}
