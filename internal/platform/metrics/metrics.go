// Package metrics declares the Prometheus metrics exposed by every service.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Outcome label values for EventsProcessed.
const (
	OutcomeProcessed    = "processed"
	OutcomeDeadLettered = "dead_lettered"
)

// Metrics groups the collectors of one service instance. Each instance owns
// its registry, which keeps tests free of global state.
type Metrics struct {
	Registry *prometheus.Registry

	// EventsProcessed counts consumed messages by final outcome.
	EventsProcessed *prometheus.CounterVec
	// HandlerFailures counts failed handling attempts (a message retried
	// three times contributes three failures).
	HandlerFailures *prometheus.CounterVec
	// DeadLettered counts messages moved to a dead-letter topic.
	DeadLettered *prometheus.CounterVec
	// ProcessingDuration observes the time spent on a message, retries
	// and backoff included.
	ProcessingDuration *prometheus.HistogramVec

	// OutboxPending is the number of outbox rows not yet published.
	OutboxPending prometheus.Gauge
	// OutboxPublished counts events relayed to Kafka.
	OutboxPublished prometheus.Counter
	// OutboxPublishFailures counts failed relay attempts.
	OutboxPublishFailures prometheus.Counter
}

// New creates the collectors and registers them on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		Registry: prometheus.NewRegistry(),
		EventsProcessed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "events_processed_total",
			Help: "Messages consumed, by topic and final outcome.",
		}, []string{"topic", "outcome"}),
		HandlerFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "event_handler_failures_total",
			Help: "Failed handling attempts, by topic.",
		}, []string{"topic"}),
		DeadLettered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "events_dead_lettered_total",
			Help: "Messages moved to a dead-letter topic, by source topic.",
		}, []string{"topic"}),
		ProcessingDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "event_processing_duration_seconds",
			Help:    "Time spent processing a message, retries included.",
			Buckets: prometheus.DefBuckets,
		}, []string{"topic"}),
		OutboxPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_pending_events",
			Help: "Outbox rows waiting to be published.",
		}),
		OutboxPublished: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_published_total",
			Help: "Events relayed from the outbox to Kafka.",
		}),
		OutboxPublishFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_publish_failures_total",
			Help: "Failed attempts to relay an outbox event.",
		}),
	}
	m.Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.EventsProcessed,
		m.HandlerFailures,
		m.DeadLettered,
		m.ProcessingDuration,
		m.OutboxPending,
		m.OutboxPublished,
		m.OutboxPublishFailures,
	)
	return m
}
