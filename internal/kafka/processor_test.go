package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakePublisher struct {
	published []Message
	err       error
}

func (f *fakePublisher) Publish(_ context.Context, msg Message) error {
	if f.err != nil {
		return f.err
	}
	f.published = append(f.published, msg)
	return nil
}

type harness struct {
	processor *processor
	dlq       *fakePublisher
	metrics   *metrics.Metrics
	sleeps    []time.Duration
}

func newHarness(maxAttempts int, handler Handler) *harness {
	h := &harness{dlq: &fakePublisher{}, metrics: metrics.New()}
	h.processor = &processor{
		group:       "test-group",
		handler:     handler,
		dlq:         h.dlq,
		maxAttempts: maxAttempts,
		backoff:     Backoff{Base: time.Millisecond, Max: 8 * time.Millisecond},
		sleep: func(_ context.Context, d time.Duration) error {
			h.sleeps = append(h.sleeps, d)
			return nil
		},
		logger:  slog.New(slog.DiscardHandler),
		metrics: h.metrics,
	}
	return h
}

func validRecord(t *testing.T) *kgo.Record {
	t.Helper()
	orderID := uuid.New()
	env, err := events.New(events.TypeOrderCreated, orderID, events.OrderCreated{OptionType: events.OptionBoost})
	require.NoError(t, err)
	value, err := json.Marshal(env)
	require.NoError(t, err)
	return &kgo.Record{
		Topic:     "order.created",
		Partition: 2,
		Offset:    41,
		Key:       []byte(orderID.String()),
		Value:     value,
		Headers:   []kgo.RecordHeader{{Key: "traceparent", Value: []byte("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01")}},
	}
}

func TestProcessSucceedsFirstTime(t *testing.T) {
	calls := 0
	h := newHarness(3, func(context.Context, events.Envelope) error { calls++; return nil })

	require.NoError(t, h.processor.process(t.Context(), validRecord(t)))

	assert.Equal(t, 1, calls)
	assert.Empty(t, h.dlq.published)
	assert.Empty(t, h.sleeps)
	assert.InDelta(t, 1, testutil.ToFloat64(h.metrics.EventsProcessed.WithLabelValues("order.created", metrics.OutcomeProcessed)), 0)
}

func TestProcessRetriesTransientFailureThenSucceeds(t *testing.T) {
	calls := 0
	h := newHarness(5, func(context.Context, events.Envelope) error {
		calls++
		if calls < 3 {
			return errors.New("database unavailable")
		}
		return nil
	})

	require.NoError(t, h.processor.process(t.Context(), validRecord(t)))

	assert.Equal(t, 3, calls)
	assert.Len(t, h.sleeps, 2, "one backoff between each attempt")
	assert.Empty(t, h.dlq.published)
	assert.InDelta(t, 2, testutil.ToFloat64(h.metrics.HandlerFailures.WithLabelValues("order.created")), 0)
}

func TestProcessDeadLettersAfterMaxAttempts(t *testing.T) {
	calls := 0
	h := newHarness(3, func(context.Context, events.Envelope) error {
		calls++
		return errors.New("still broken")
	})
	record := validRecord(t)

	require.NoError(t, h.processor.process(t.Context(), record), "a dead-lettered record is settled")

	assert.Equal(t, 3, calls)
	assert.Len(t, h.sleeps, 2)
	require.Len(t, h.dlq.published, 1)

	dead := h.dlq.published[0]
	assert.Equal(t, "order.created.dlq", dead.Topic)
	assert.Equal(t, string(record.Key), dead.Key, "the partition key is preserved")
	assert.Equal(t, record.Value, dead.Value, "the payload is preserved untouched")
	assert.Equal(t, "order.created", dead.Headers[HeaderDLQOriginalTopic])
	assert.Equal(t, "2", dead.Headers[HeaderDLQOriginalPartition])
	assert.Equal(t, "41", dead.Headers[HeaderDLQOriginalOffset])
	assert.Equal(t, "test-group", dead.Headers[HeaderDLQConsumerGroup])
	assert.Equal(t, "still broken", dead.Headers[HeaderDLQError])
	assert.Equal(t, "3", dead.Headers[HeaderDLQAttempts])
	assert.NotEmpty(t, dead.Headers[HeaderDLQFailedAt])
	assert.NotEmpty(t, dead.Headers["traceparent"], "original headers are kept")

	assert.InDelta(t, 1, testutil.ToFloat64(h.metrics.DeadLettered.WithLabelValues("order.created")), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(h.metrics.HandlerFailures.WithLabelValues("order.created")), 0)
}

func TestProcessDeadLettersPermanentErrorWithoutRetry(t *testing.T) {
	calls := 0
	h := newHarness(5, func(context.Context, events.Envelope) error {
		calls++
		return Permanent(errors.New("unknown option"))
	})

	require.NoError(t, h.processor.process(t.Context(), validRecord(t)))

	assert.Equal(t, 1, calls)
	assert.Empty(t, h.sleeps)
	require.Len(t, h.dlq.published, 1)
	assert.Equal(t, "1", h.dlq.published[0].Headers[HeaderDLQAttempts])
}

func TestProcessDeadLettersUndecodableMessageWithoutCallingHandler(t *testing.T) {
	calls := 0
	h := newHarness(5, func(context.Context, events.Envelope) error { calls++; return nil })
	record := &kgo.Record{Topic: "order.created", Value: []byte("not-json")}

	require.NoError(t, h.processor.process(t.Context(), record))

	assert.Zero(t, calls)
	require.Len(t, h.dlq.published, 1)
	assert.Equal(t, "0", h.dlq.published[0].Headers[HeaderDLQAttempts])
	assert.Contains(t, h.dlq.published[0].Headers[HeaderDLQError], "invalid event envelope")
}

func TestProcessRecoversFromHandlerPanic(t *testing.T) {
	h := newHarness(2, func(context.Context, events.Envelope) error { panic("boom") })

	require.NoError(t, h.processor.process(t.Context(), validRecord(t)))

	require.Len(t, h.dlq.published, 1)
	assert.Contains(t, h.dlq.published[0].Headers[HeaderDLQError], "handler panic: boom")
}

func TestProcessFailsWhenDeadLetterPublishFails(t *testing.T) {
	h := newHarness(1, func(context.Context, events.Envelope) error { return errors.New("broken") })
	h.dlq.err = errors.New("broker down")

	err := h.processor.process(t.Context(), validRecord(t))

	require.Error(t, err, "the record must stay uncommitted when it cannot be dead-lettered")
	assert.ErrorContains(t, err, "broker down")
}

func TestProcessStopsOnShutdownWithoutDeadLettering(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	h := newHarness(5, func(context.Context, events.Envelope) error {
		cancel() // shutdown requested while the handler is failing
		return errors.New("interrupted")
	})

	err := h.processor.process(ctx, validRecord(t))

	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, h.dlq.published, "an interrupted message is redelivered, not dead-lettered")
}

func TestReplayRecordRestoresOriginalMessage(t *testing.T) {
	dead := &kgo.Record{
		Topic: "payment.succeeded.dlq",
		Key:   []byte("order-1"),
		Value: []byte(`{"a":1}`),
		Headers: []kgo.RecordHeader{
			{Key: "traceparent", Value: []byte("00-abc")},
			{Key: HeaderDLQOriginalTopic, Value: []byte("payment.succeeded")},
			{Key: HeaderDLQError, Value: []byte("boom")},
			{Key: HeaderDLQAttempts, Value: []byte("5")},
		},
	}

	record := replayRecord(dead, "fallback")

	assert.Equal(t, "payment.succeeded", record.Topic)
	assert.Equal(t, dead.Key, record.Key)
	assert.Equal(t, dead.Value, record.Value)
	assert.Equal(t, []kgo.RecordHeader{{Key: "traceparent", Value: []byte("00-abc")}}, record.Headers)
}

func TestSleepReturnsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, sleep(ctx, time.Hour), context.Canceled)
	require.NoError(t, sleep(t.Context(), time.Millisecond))
}
