// Package app is the runtime shared by the three services: it wires the
// database, the outbox relay, the Kafka consumer and the HTTP server, and
// runs them until the process is asked to stop.
package app

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
	"github.com/Oualid-coder/go-event-orders/internal/outbox"
	"github.com/Oualid-coder/go-event-orders/internal/platform/config"
	"github.com/Oualid-coder/go-event-orders/internal/platform/httpserver"
	"github.com/Oualid-coder/go-event-orders/internal/platform/logging"
	"github.com/Oualid-coder/go-event-orders/internal/platform/metrics"
	"github.com/Oualid-coder/go-event-orders/internal/platform/postgres"
	"github.com/Oualid-coder/go-event-orders/internal/platform/telemetry"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

// Spec describes what is specific to a service.
type Spec struct {
	// Migrations is the schema of the service's own database.
	Migrations fs.FS
	// ConsumerGroup identifies the service in Kafka.
	ConsumerGroup string
	// Topics are the topics the service consumes.
	Topics []string
	// Build creates the service components once the infrastructure is up.
	Build func(deps Deps) Components
}

// Deps is the infrastructure handed to a service.
type Deps struct {
	Pool   *pgxpool.Pool
	Logger *slog.Logger
}

// Components are the entry points of a service.
type Components struct {
	// Handler processes consumed events.
	Handler kafka.Handler
	// API is mounted at the root of the HTTP server; nil when the service
	// has no public API.
	API http.Handler
}

// Main is the body shared by every service binary. build reads the
// service-specific settings. It returns the process exit code.
func Main(serviceName string, build func(l *config.Loader) Spec) int {
	loader := config.NewLoader()
	cfg := config.LoadCommon(loader, serviceName)
	spec := build(loader)
	if err := loader.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "invalid configuration:\n%v\n", err)
		return 1
	}

	logger := logging.New(os.Stdout, cfg.LogLevel, cfg.ServiceName)

	// SIGTERM is what Kubernetes and docker stop send; SIGINT is Ctrl-C.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.Setup(ctx, cfg.ServiceName, cfg.OTLPEndpoint)
	if err != nil {
		logger.ErrorContext(ctx, "telemetry setup failed", "error", err)
		return 1
	}

	runErr := Run(ctx, cfg, spec, logger)

	flushCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := shutdownTracing(flushCtx); err != nil {
		logger.WarnContext(flushCtx, "flushing traces failed", "error", err)
	}

	if runErr != nil {
		logger.ErrorContext(flushCtx, "service stopped with error", "error", runErr)
		return 1
	}
	logger.InfoContext(flushCtx, "service stopped cleanly")
	return 0
}

// Run starts a service and blocks until ctx is cancelled or a component
// fails. Whatever the cause, every component is stopped before it returns.
func Run(ctx context.Context, cfg config.Common, spec Spec, logger *slog.Logger) error {
	pool, err := postgres.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := postgres.Migrate(ctx, pool, spec.Migrations); err != nil {
		return err
	}

	if cfg.EnsureTopics {
		if err := ensureTopics(ctx, cfg); err != nil {
			return err
		}
	}

	producer, err := kafka.NewProducer(cfg.KafkaBrokers, cfg.ServiceName)
	if err != nil {
		return err
	}
	defer producer.Close()

	m := metrics.New()
	components := spec.Build(Deps{Pool: pool, Logger: logger})

	consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers:     cfg.KafkaBrokers,
		Group:       spec.ConsumerGroup,
		Topics:      spec.Topics,
		MaxAttempts: cfg.ConsumerMaxAttempts,
		Backoff:     kafka.Backoff{Base: cfg.ConsumerBackoffBase, Max: cfg.ConsumerBackoffMax},
	}, components.Handler, producer, logger.With("component", "consumer"), m)
	if err != nil {
		return err
	}

	relay := outbox.NewRelay(pool, producer, cfg.OutboxPollInterval, cfg.OutboxBatchSize, logger.With("component", "outbox-relay"), m)

	router := chi.NewRouter()
	router.Use(middleware.Recoverer)
	httpserver.RegisterOps(router, m.Registry, map[string]httpserver.Check{
		"postgres": pool.Ping,
		"kafka":    producer.Ping,
	})
	if components.API != nil {
		router.Mount("/", components.API)
	}

	logger.InfoContext(ctx, "service starting", "consumer_group", spec.ConsumerGroup, "topics", spec.Topics)

	// The first component to fail cancels the others; a cancelled ctx
	// (SIGTERM) makes each of them drain and return nil.
	group, groupCtx := errgroup.WithContext(ctx)
	group.Go(func() error { return consumer.Run(groupCtx) })
	group.Go(func() error { return relay.Run(groupCtx) })
	group.Go(func() error {
		return httpserver.Run(groupCtx, cfg.HTTPAddr, router, cfg.ShutdownTimeout, logger)
	})
	return group.Wait()
}

// ensureTopics creates every business topic and its dead-letter topic.
func ensureTopics(ctx context.Context, cfg config.Common) error {
	topics := events.AllTopics()
	for _, topic := range events.AllTopics() {
		topics = append(topics, events.DLQTopic(topic))
	}
	//nolint:gosec // partition count is validated at startup and small
	return kafka.EnsureTopics(ctx, cfg.KafkaBrokers, int32(cfg.TopicPartitions), topics...)
}
