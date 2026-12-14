// Package kafka wraps the franz-go client with the delivery semantics this
// system relies on: keyed production, at-least-once consumption with offsets
// committed after processing, retries with backoff, dead-lettering and
// dead-letter replay.
package kafka

import (
	"context"
	"maps"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// Headers attached to a message when it is moved to a dead-letter topic.
const (
	HeaderDLQPrefix            = "x-dlq-"
	HeaderDLQOriginalTopic     = "x-dlq-original-topic"
	HeaderDLQOriginalPartition = "x-dlq-original-partition"
	HeaderDLQOriginalOffset    = "x-dlq-original-offset"
	HeaderDLQConsumerGroup     = "x-dlq-consumer-group"
	HeaderDLQError             = "x-dlq-error"
	HeaderDLQAttempts          = "x-dlq-attempts"
	HeaderDLQFailedAt          = "x-dlq-failed-at"
)

// Message is a record to publish. Key selects the partition: all messages
// sharing a key are delivered in order.
type Message struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

// Publisher publishes a message and returns once the broker acknowledged it.
type Publisher interface {
	Publish(ctx context.Context, msg Message) error
}

func (m Message) record() *kgo.Record {
	record := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
	for k, v := range m.Headers {
		record.Headers = append(record.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}
	return record
}

func headersOf(record *kgo.Record) map[string]string {
	headers := make(map[string]string, len(record.Headers))
	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}
	return headers
}

// InjectTraceContext returns a copy of headers carrying the W3C trace
// context of ctx, so that a trace survives the hop through Kafka.
func InjectTraceContext(ctx context.Context, headers map[string]string) map[string]string {
	out := maps.Clone(headers)
	if out == nil {
		out = make(map[string]string)
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(out))
	return out
}

// ExtractTraceContext returns ctx enriched with the trace context found in
// headers, if any.
func ExtractTraceContext(ctx context.Context, headers map[string]string) context.Context {
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(headers))
}
