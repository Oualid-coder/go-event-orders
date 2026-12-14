//go:build integration

// Package testutil starts the real dependencies (PostgreSQL, Redpanda) used
// by integration tests, with testcontainers.
package testutil

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/platform/postgres"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Images under test, pinned to the versions used by docker-compose.
const (
	PostgresImage = "postgres:16.16-alpine"
	RedpandaImage = "docker.redpanda.com/redpandadata/redpanda:v26.2.2"
)

// Infra is the set of containers shared by the tests of a package.
type Infra struct {
	// Brokers is empty when Kafka was not requested.
	Brokers []string

	adminURL   string
	containers []testcontainers.Container
}

// Main runs the tests of a package against fresh containers. Call it from
// TestMain; ready receives the infrastructure before the tests start.
func Main(m *testing.M, withKafka bool, ready func(*Infra)) {
	infra, err := start(context.Background(), withKafka)
	if err != nil {
		infra.stop()
		fmt.Fprintf(os.Stderr, "start test infrastructure: %v\n", err)
		os.Exit(1)
	}
	ready(infra)
	code := m.Run()
	infra.stop()
	os.Exit(code)
}

func start(ctx context.Context, withKafka bool) (*Infra, error) {
	infra := &Infra{}

	pg, err := tcpostgres.Run(ctx, PostgresImage,
		tcpostgres.WithDatabase("postgres"),
		tcpostgres.WithUsername("test"),
		tcpostgres.WithPassword("test"),
		tcpostgres.BasicWaitStrategies(),
	)
	if pg != nil {
		infra.containers = append(infra.containers, pg)
	}
	if err != nil {
		return infra, fmt.Errorf("start postgres: %w", err)
	}
	if infra.adminURL, err = pg.ConnectionString(ctx, "sslmode=disable"); err != nil {
		return infra, fmt.Errorf("postgres connection string: %w", err)
	}

	if withKafka {
		rp, err := redpanda.Run(ctx, RedpandaImage)
		if rp != nil {
			infra.containers = append(infra.containers, rp)
		}
		if err != nil {
			return infra, fmt.Errorf("start redpanda: %w", err)
		}
		broker, err := rp.KafkaSeedBroker(ctx)
		if err != nil {
			return infra, fmt.Errorf("redpanda broker address: %w", err)
		}
		infra.Brokers = []string{broker}
	}
	return infra, nil
}

func (i *Infra) stop() {
	for _, container := range i.containers {
		if err := testcontainers.TerminateContainer(container); err != nil {
			fmt.Fprintf(os.Stderr, "terminate container: %v\n", err)
		}
	}
}

// NewDatabase creates an empty database, applies migrations and returns a
// pool on it together with its URL. Each test gets its own database, so
// tests never see each other's rows.
func (i *Infra) NewDatabase(t *testing.T, migrations fs.FS) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	name := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")

	admin, err := pgxpool.New(ctx, i.adminURL)
	require.NoError(t, err)
	defer admin.Close()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err)

	url := strings.Replace(i.adminURL, "/postgres?", "/"+name+"?", 1)
	pool, err := postgres.Connect(ctx, url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	require.NoError(t, postgres.Migrate(ctx, pool, migrations))
	return pool, url
}

// Logger returns a logger that discards its output unless TEST_LOGS is set.
func Logger() *slog.Logger {
	if os.Getenv("TEST_LOGS") == "" {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// Count returns the result of a SELECT count(*) query.
func Count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, pool.QueryRow(context.Background(), query, args...).Scan(&n))
	return n
}

// ReadTopic reads topic from its beginning until match has accepted want
// records or the timeout expires, and returns the accepted records.
func ReadTopic(t *testing.T, brokers []string, topic string, want int, timeout time.Duration, match func(*kgo.Record) bool) []*kgo.Record {
	t.Helper()
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	require.NoError(t, err)
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	var matched []*kgo.Record
	for len(matched) < want && ctx.Err() == nil {
		fetches := client.PollFetches(ctx)
		fetches.EachRecord(func(record *kgo.Record) {
			if match(record) {
				matched = append(matched, record)
			}
		})
	}
	return matched
}

// Header returns the value of a record header, or "" when absent.
func Header(record *kgo.Record, key string) string {
	for _, h := range record.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
