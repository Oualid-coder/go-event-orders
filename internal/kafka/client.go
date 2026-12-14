package kafka

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/Oualid-coder/go-event-orders/kafka"

// Producer publishes messages synchronously. The underlying client is
// idempotent and waits for all in-sync replicas (franz-go defaults), so an
// acknowledged message is neither lost nor duplicated by producer retries.
type Producer struct {
	client *kgo.Client
}

// NewProducer connects a producer to the cluster.
func NewProducer(brokers []string, clientID string) (*Producer, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ClientID(clientID),
		// Hash the key (murmur2, like the Java client) so that every event
		// of an order lands on the same partition.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RecordDeliveryTimeout(15*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return &Producer{client: client}, nil
}

// Publish sends msg and waits for the broker acknowledgement. The trace
// context found in the message headers (or in ctx) is continued with a
// producer span and forwarded to consumers.
func (p *Producer) Publish(ctx context.Context, msg Message) error {
	ctx = ExtractTraceContext(ctx, msg.Headers)
	ctx, span := otel.Tracer(tracerName).Start(ctx, msg.Topic+" publish",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", msg.Topic),
			attribute.String("messaging.kafka.message.key", msg.Key),
		),
	)
	defer span.End()
	msg.Headers = InjectTraceContext(ctx, msg.Headers)

	if err := p.client.ProduceSync(ctx, msg.record()).FirstErr(); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "publish failed")
		return fmt.Errorf("publish to %s: %w", msg.Topic, err)
	}
	return nil
}

// Ping reports whether the cluster is reachable.
func (p *Producer) Ping(ctx context.Context) error {
	if err := p.client.Ping(ctx); err != nil {
		return fmt.Errorf("ping kafka: %w", err)
	}
	return nil
}

// Close flushes buffered records and releases the connection.
func (p *Producer) Close() { p.client.Close() }

// EnsureTopics creates the given topics when they do not exist yet. It is
// meant for local and test environments; elsewhere topics are provisioned
// with the cluster.
func EnsureTopics(ctx context.Context, brokers []string, partitions int32, topics ...string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return fmt.Errorf("create kafka admin client: %w", err)
	}
	defer client.Close()

	// A replication factor of -1 selects the broker default.
	responses, err := kadm.NewClient(client).CreateTopics(ctx, partitions, -1, nil, topics...)
	if err != nil {
		return fmt.Errorf("create topics: %w", err)
	}
	for _, response := range responses.Sorted() {
		if response.Err != nil && !errors.Is(response.Err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("create topic %s: %w", response.Topic, response.Err)
		}
	}
	return nil
}
