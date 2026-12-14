// Package events defines the event contract shared by every service: the
// common envelope, the event types, their payloads and the topic layout.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// CurrentVersion is the schema version stamped on every envelope produced by
// this codebase. Consumers reject versions they do not know.
const CurrentVersion = 1

// Type identifies the kind of fact an envelope carries.
type Type string

// Event types. Each one is published on the topic of the same name.
const (
	TypeOrderCreated     Type = "order.created"
	TypePaymentSucceeded Type = "payment.succeeded"
	TypePaymentFailed    Type = "payment.failed"
	TypeOptionActivated  Type = "option.activated"
)

// Topic returns the Kafka topic an event type is published on.
func (t Type) Topic() string { return string(t) }

// DLQTopic returns the dead-letter topic paired with a topic.
func DLQTopic(topic string) string { return topic + ".dlq" }

// AllTopics lists every business topic, without the dead-letter topics.
func AllTopics() []string {
	return []string{
		TypeOrderCreated.Topic(),
		TypePaymentSucceeded.Topic(),
		TypePaymentFailed.Topic(),
		TypeOptionActivated.Topic(),
	}
}

// Envelope is the wire format of every event. EventID is the deduplication
// key used by consumers; OrderID is the partition key.
type Envelope struct {
	EventID    uuid.UUID       `json:"event_id"`
	EventType  Type            `json:"event_type"`
	OccurredAt time.Time       `json:"occurred_at"`
	OrderID    uuid.UUID       `json:"order_id"`
	Version    int             `json:"version"`
	Payload    json.RawMessage `json:"payload"`
}

// New builds an envelope around payload with a fresh event ID.
func New(eventType Type, orderID uuid.UUID, payload any) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, fmt.Errorf("marshal %s payload: %w", eventType, err)
	}
	id, err := uuid.NewV7()
	if err != nil {
		return Envelope{}, fmt.Errorf("generate event id: %w", err)
	}
	return Envelope{
		EventID:    id,
		EventType:  eventType,
		OccurredAt: time.Now().UTC().Truncate(time.Microsecond),
		OrderID:    orderID,
		Version:    CurrentVersion,
		Payload:    raw,
	}, nil
}

// ErrInvalidEnvelope is returned when a message cannot be interpreted as an
// envelope. It is a permanent failure: retrying cannot fix the bytes.
var ErrInvalidEnvelope = errors.New("invalid event envelope")

// Decode parses and validates an envelope.
func Decode(data []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return Envelope{}, fmt.Errorf("%w: %w", ErrInvalidEnvelope, err)
	}
	if err := env.Validate(); err != nil {
		return Envelope{}, err
	}
	return env, nil
}

// Validate checks the envelope invariants every consumer relies on.
func (e Envelope) Validate() error {
	switch {
	case e.EventID == uuid.Nil:
		return fmt.Errorf("%w: missing event_id", ErrInvalidEnvelope)
	case e.OrderID == uuid.Nil:
		return fmt.Errorf("%w: missing order_id", ErrInvalidEnvelope)
	case e.EventType == "":
		return fmt.Errorf("%w: missing event_type", ErrInvalidEnvelope)
	case e.OccurredAt.IsZero():
		return fmt.Errorf("%w: missing occurred_at", ErrInvalidEnvelope)
	case e.Version != CurrentVersion:
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidEnvelope, e.Version)
	case len(e.Payload) == 0 || string(e.Payload) == "null":
		return fmt.Errorf("%w: missing payload", ErrInvalidEnvelope)
	}
	return nil
}

// DecodePayload unmarshals the envelope payload into T.
func DecodePayload[T any](e Envelope) (T, error) {
	var payload T
	if err := json.Unmarshal(e.Payload, &payload); err != nil {
		return payload, fmt.Errorf("%w: decode %s payload: %w", ErrInvalidEnvelope, e.EventType, err)
	}
	return payload, nil
}
