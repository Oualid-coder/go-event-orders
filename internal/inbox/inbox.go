// Package inbox makes event handling idempotent.
//
// Kafka delivers at-least-once, so a consumer can see the same event several
// times (redelivery after a crash, a rebalance, a dead-letter replay). The
// inbox records the ID of each handled event in the same database
// transaction as the business effect: either both are committed or neither
// is, and a replayed event finds its ID already present and is skipped.
package inbox

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Process runs fn at most once per event ID.
//
// It opens a transaction, claims the event ID and, if the claim succeeds,
// runs fn inside the same transaction. It returns false, without calling fn,
// when the event was already processed. When fn fails nothing is committed,
// the claim included, so the event can be retried.
//
// Two deliveries of the same event racing each other are safe: the second
// insert waits on the unique index until the first transaction ends, then
// either sees the conflict (committed) or claims the event (rolled back).
func Process(ctx context.Context, pool *pgxpool.Pool, eventID uuid.UUID, fn func(ctx context.Context, tx pgx.Tx) error) (processed bool, err error) {
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT (event_id) DO NOTHING`, eventID)
		if err != nil {
			return fmt.Errorf("claim event %s: %w", eventID, err)
		}
		if tag.RowsAffected() == 0 {
			return nil // duplicate delivery
		}
		processed = true
		return fn(ctx, tx)
	})
	if err != nil {
		return false, err
	}
	return processed, nil
}

// Seen reports whether an event was already processed. It is an optimisation
// that lets a handler skip expensive work before calling Process; Process
// remains the only source of truth.
func Seen(ctx context.Context, pool *pgxpool.Pool, eventID uuid.UUID) (bool, error) {
	var seen bool
	err := pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM processed_events WHERE event_id = $1)`, eventID).Scan(&seen)
	if err != nil {
		return false, fmt.Errorf("look up event %s: %w", eventID, err)
	}
	return seen, nil
}
