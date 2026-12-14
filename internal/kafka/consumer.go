package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/platform/logging"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Handler applies the business effect of an event. It must be idempotent:
// the same event can be delivered more than once.
type Handler func(ctx context.Context, env events.Envelope) error

// permanentError marks a failure that retrying cannot fix.
type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent wraps err so that the consumer skips the remaining retries and
// dead-letters the message immediately.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

func isPermanent(err error) bool {
	var perm *permanentError
	return errors.As(err, &perm) || errors.Is(err, events.ErrInvalidEnvelope)
}

// ConsumerConfig configures a consumer group member.
type ConsumerConfig struct {
	Brokers []string
	Group   string
	Topics  []string
	// MaxAttempts is the number of handling attempts before a message is
	// dead-lettered.
	MaxAttempts int
	Backoff     Backoff
}

// maxPollRecords bounds the work done between two commits, and therefore
// the number of messages redelivered after a crash.
const maxPollRecords = 100

// Consumer reads topics as a member of a consumer group and feeds each
// record to a Handler.
//
// Delivery is at-least-once: offsets are committed only after a record has
// been handled or dead-lettered. Records of a partition are handled one at a
// time, in order, and retries block the partition, so per-key ordering is
// preserved.
type Consumer struct {
	client    *kgo.Client
	processor *processor
	logger    *slog.Logger
}

// NewConsumer joins the consumer group. dlq receives messages that exhaust
// their attempts.
func NewConsumer(cfg ConsumerConfig, handler Handler, dlq Publisher, logger *slog.Logger, m *metrics.Metrics) (*Consumer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.Group),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets are committed explicitly, after processing.
		kgo.DisableAutoCommit(),
		// A rebalance must not revoke a partition while one of its records
		// is being processed: another member would process it concurrently.
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka consumer: %w", err)
	}
	return &Consumer{
		client: client,
		processor: &processor{
			group:       cfg.Group,
			handler:     handler,
			dlq:         dlq,
			maxAttempts: cfg.MaxAttempts,
			backoff:     cfg.Backoff,
			sleep:       sleep,
			logger:      logger,
			metrics:     m,
		},
		logger: logger,
	}, nil
}

// Run consumes until ctx is cancelled. On cancellation it stops taking new
// records, commits what was processed and leaves the group cleanly.
//
// It returns an error when a record can neither be handled nor
// dead-lettered: the record is left uncommitted and will be redelivered once
// the service restarts.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.client.CloseAllowingRebalance()

	for ctx.Err() == nil {
		fetches := c.client.PollRecords(ctx, maxPollRecords)
		err := c.handleFetches(ctx, fetches)
		c.client.AllowRebalance()
		if err != nil {
			return err
		}
	}
	return nil
}

func (c *Consumer) handleFetches(ctx context.Context, fetches kgo.Fetches) error {
	if fetches.IsClientClosed() {
		return nil
	}
	fetches.EachError(func(topic string, partition int32, err error) {
		if !errors.Is(err, context.Canceled) {
			c.logger.ErrorContext(ctx, "fetch failed", "topic", topic, "partition", partition, "error", err)
		}
	})

	var (
		processed  []*kgo.Record
		processErr error
	)
	fetches.EachRecord(func(record *kgo.Record) {
		if processErr != nil || ctx.Err() != nil {
			return
		}
		if err := c.processor.process(ctx, record); err != nil {
			processErr = err
			return
		}
		processed = append(processed, record)
	})

	// Commit what was fully processed, even when shutting down: the commit
	// must outlive the cancelled context.
	if len(processed) > 0 {
		commitCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if err := c.client.CommitRecords(commitCtx, processed...); err != nil {
			// Not fatal: the records will be redelivered and deduplicated.
			c.logger.ErrorContext(ctx, "offset commit failed", "error", err)
		}
	}

	if processErr != nil && !errors.Is(processErr, context.Canceled) {
		return processErr
	}
	return nil
}

// Ping reports whether the cluster is reachable.
func (c *Consumer) Ping(ctx context.Context) error {
	if err := c.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping kafka: %w", err)
	}
	return nil
}

// processor handles one record: decode, retry with backoff, dead-letter.
// It is separated from the poll loop so it can be tested without a broker.
type processor struct {
	group       string
	handler     Handler
	dlq         Publisher
	maxAttempts int
	backoff     Backoff
	sleep       func(ctx context.Context, d time.Duration) error
	logger      *slog.Logger
	metrics     *metrics.Metrics
}

// process returns nil once the record is settled (handled or dead-lettered)
// and its offset can be committed.
func (p *processor) process(ctx context.Context, record *kgo.Record) error {
	start := time.Now()
	defer func() {
		p.metrics.ProcessingDuration.WithLabelValues(record.Topic).Observe(time.Since(start).Seconds())
	}()

	ctx = ExtractTraceContext(ctx, headersOf(record))
	ctx, span := otel.Tracer(tracerName).Start(ctx, record.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", record.Topic),
			attribute.String("messaging.consumer.group.name", p.group),
			attribute.Int64("messaging.kafka.offset", record.Offset),
		),
	)
	defer span.End()

	attempts, err := p.handleWithRetry(ctx, record)
	if err == nil {
		p.metrics.EventsProcessed.WithLabelValues(record.Topic, metrics.OutcomeProcessed).Inc()
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	span.RecordError(err)
	span.SetStatus(codes.Error, "dead-lettered")
	if dlqErr := p.deadLetter(ctx, record, err, attempts); dlqErr != nil {
		return fmt.Errorf("dead-letter record %s/%d@%d: %w", record.Topic, record.Partition, record.Offset, dlqErr)
	}
	p.metrics.DeadLettered.WithLabelValues(record.Topic).Inc()
	p.metrics.EventsProcessed.WithLabelValues(record.Topic, metrics.OutcomeDeadLettered).Inc()
	return nil
}

// handleWithRetry returns the number of attempts made and the last error.
func (p *processor) handleWithRetry(ctx context.Context, record *kgo.Record) (int, error) {
	env, err := events.Decode(record.Value)
	if err != nil {
		p.logger.ErrorContext(ctx, "undecodable message", "topic", record.Topic, "error", err)
		return 0, err
	}
	ctx = logging.WithEvent(ctx, env.OrderID, env.EventID)

	for attempt := 1; ; attempt++ {
		err = p.safeHandle(ctx, env)
		if err == nil {
			return attempt, nil
		}
		if ctx.Err() != nil {
			return attempt, ctx.Err()
		}
		p.metrics.HandlerFailures.WithLabelValues(record.Topic).Inc()

		if isPermanent(err) || attempt >= p.maxAttempts {
			p.logger.ErrorContext(ctx, "event handling failed, giving up",
				"topic", record.Topic, "event_type", env.EventType, "attempt", attempt, "error", err)
			return attempt, err
		}

		delay := p.backoff.Delay(attempt)
		p.logger.WarnContext(ctx, "event handling failed, will retry",
			"topic", record.Topic, "event_type", env.EventType, "attempt", attempt, "retry_in", delay.String(), "error", err)
		if err := p.sleep(ctx, delay); err != nil {
			return attempt, err
		}
	}
}

// safeHandle converts a handler panic into an error so that one bad message
// cannot take the whole consumer down.
func (p *processor) safeHandle(ctx context.Context, env events.Envelope) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("handler panic: %v", r)
		}
	}()
	return p.handler(ctx, env)
}

func (p *processor) deadLetter(ctx context.Context, record *kgo.Record, cause error, attempts int) error {
	headers := headersOf(record)
	headers[HeaderDLQOriginalTopic] = record.Topic
	headers[HeaderDLQOriginalPartition] = strconv.FormatInt(int64(record.Partition), 10)
	headers[HeaderDLQOriginalOffset] = strconv.FormatInt(record.Offset, 10)
	headers[HeaderDLQConsumerGroup] = p.group
	headers[HeaderDLQError] = cause.Error()
	headers[HeaderDLQAttempts] = strconv.Itoa(attempts)
	headers[HeaderDLQFailedAt] = time.Now().UTC().Format(time.RFC3339)

	return p.dlq.Publish(ctx, Message{
		Topic:   events.DLQTopic(record.Topic),
		Key:     string(record.Key),
		Value:   record.Value,
		Headers: headers,
	})
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
