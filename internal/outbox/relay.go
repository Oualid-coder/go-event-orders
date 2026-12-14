package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/platform/logging"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// relayLockID is the advisory lock that elects the active relay of a
// database. Each service owns its database, so one constant is enough.
const relayLockID int64 = 0x6f7574626f78 // "outbox"

// Relay publishes pending outbox rows to Kafka.
type Relay struct {
	pool      *pgxpool.Pool
	publisher kafka.Publisher
	interval  time.Duration
	batchSize int
	logger    *slog.Logger
	metrics   *metrics.Metrics
}

// NewRelay returns a relay polling the outbox every interval.
func NewRelay(pool *pgxpool.Pool, publisher kafka.Publisher, interval time.Duration, batchSize int, logger *slog.Logger, m *metrics.Metrics) *Relay {
	return &Relay{pool: pool, publisher: publisher, interval: interval, batchSize: batchSize, logger: logger, metrics: m}
}

// Run publishes pending events until ctx is cancelled. Failures are logged
// and retried on the next tick: rows stay pending until acknowledged.
func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	for {
		// Drain: keep going while full batches come back.
		for ctx.Err() == nil {
			published, err := r.Flush(ctx)
			if err != nil && ctx.Err() == nil {
				r.logger.ErrorContext(ctx, "outbox relay pass failed", "error", err)
			}
			if err != nil || published < r.batchSize {
				break
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

type row struct {
	seq     int64
	eventID uuid.UUID
	message kafka.Message
}

// Flush runs one relay pass and returns the number of events published.
//
// The pass runs in a transaction holding an advisory lock, so a single relay
// is active per database even with several replicas: rows are published in
// insertion order, which preserves the order of events sharing a key. On the
// first publish failure the pass stops, again to preserve order.
func (r *Relay) Flush(ctx context.Context) (published int, err error) {
	// Bookkeeping must complete even if shutdown is requested mid-pass,
	// otherwise events already published would be published again.
	dbCtx := context.WithoutCancel(ctx)

	tx, err := r.pool.Begin(dbCtx)
	if err != nil {
		return 0, fmt.Errorf("begin relay transaction: %w", err)
	}
	defer func() {
		if rbErr := tx.Rollback(dbCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback relay transaction: %w", rbErr))
		}
	}()

	var leader bool
	if err := tx.QueryRow(dbCtx, `SELECT pg_try_advisory_xact_lock($1)`, relayLockID).Scan(&leader); err != nil {
		return 0, fmt.Errorf("acquire relay lock: %w", err)
	}
	if !leader {
		return 0, nil // another replica is relaying
	}

	batch, err := r.pendingBatch(dbCtx, tx)
	if err != nil {
		return 0, err
	}

	sent, publishErr, err := r.publishBatch(ctx, dbCtx, tx, batch)
	if err != nil {
		return 0, err
	}

	var pending int64
	if err := tx.QueryRow(dbCtx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&pending); err != nil {
		return 0, fmt.Errorf("count pending events: %w", err)
	}
	if err := tx.Commit(dbCtx); err != nil {
		return 0, fmt.Errorf("commit relay transaction: %w", err)
	}

	r.metrics.OutboxPending.Set(float64(pending))
	r.metrics.OutboxPublished.Add(float64(len(sent)))
	if publishErr != nil {
		return len(sent), fmt.Errorf("publish outbox event: %w", publishErr)
	}
	return len(sent), nil
}

// publishBatch publishes batch in order and records the outcome in tx. It
// returns the rows published, the publish error that stopped the batch (if
// any), and a bookkeeping error.
func (r *Relay) publishBatch(ctx, dbCtx context.Context, tx pgx.Tx, batch []row) (sent []int64, publishErr, err error) {
	for _, item := range batch {
		if ctx.Err() != nil {
			break
		}
		if publishErr = r.publisher.Publish(ctx, item.message); publishErr != nil {
			r.metrics.OutboxPublishFailures.Inc()
			if _, err := tx.Exec(dbCtx,
				`UPDATE outbox SET attempts = attempts + 1, last_error = $2 WHERE seq = $1`,
				item.seq, publishErr.Error()); err != nil {
				return nil, nil, fmt.Errorf("record publish failure: %w", err)
			}
			break
		}
		sent = append(sent, item.seq)
		r.logger.DebugContext(logging.WithEvent(ctx, uuid.Nil, item.eventID), "outbox event published", "topic", item.message.Topic)
	}

	if len(sent) > 0 {
		if _, err := tx.Exec(dbCtx,
			`UPDATE outbox SET published_at = now(), attempts = attempts + 1 WHERE seq = ANY($1)`, sent); err != nil {
			return nil, nil, fmt.Errorf("mark events published: %w", err)
		}
	}
	return sent, publishErr, nil
}

func (r *Relay) pendingBatch(ctx context.Context, tx pgx.Tx) ([]row, error) {
	rows, err := tx.Query(ctx,
		`SELECT seq, event_id, topic, partition_key, payload, headers
		   FROM outbox
		  WHERE published_at IS NULL
		  ORDER BY seq
		  LIMIT $1`, r.batchSize)
	if err != nil {
		return nil, fmt.Errorf("select pending events: %w", err)
	}
	batch, err := pgx.CollectRows(rows, func(collectable pgx.CollectableRow) (row, error) {
		var (
			item    row
			headers []byte
		)
		if err := collectable.Scan(&item.seq, &item.eventID, &item.message.Topic, &item.message.Key, &item.message.Value, &headers); err != nil {
			return row{}, err
		}
		if err := json.Unmarshal(headers, &item.message.Headers); err != nil {
			return row{}, fmt.Errorf("decode headers of event %s: %w", item.eventID, err)
		}
		return item, nil
	})
	if err != nil {
		return nil, fmt.Errorf("read pending events: %w", err)
	}
	return batch, nil
}
