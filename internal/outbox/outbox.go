// Package outbox implements the transactional outbox pattern.
//
// A service never writes to its database and to Kafka in the same code path
// (a "dual write"): if the process dies between the two, they disagree
// forever. Instead the event is inserted into the outbox table in the same
// transaction as the business change, and a Relay publishes outbox rows to
// Kafka afterwards. The event is therefore published if and only if the
// change was committed — at least once, since the relay can crash between
// publishing and marking the row.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"

	"github.com/jackc/pgx/v5"
)

// Insert stores env in the outbox as part of tx. The current trace context
// is saved with the row so that the trace continues when the relay publishes
// it later, from another goroutine.
func Insert(ctx context.Context, tx pgx.Tx, env events.Envelope) error {
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal event %s: %w", env.EventID, err)
	}
	headers, err := json.Marshal(kafka.InjectTraceContext(ctx, nil))
	if err != nil {
		return fmt.Errorf("marshal event headers: %w", err)
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (event_id, topic, partition_key, payload, headers) VALUES ($1, $2, $3, $4, $5)`,
		env.EventID, env.EventType.Topic(), env.OrderID.String(), payload, headers)
	if err != nil {
		return fmt.Errorf("insert event %s into outbox: %w", env.EventID, err)
	}
	return nil
}
