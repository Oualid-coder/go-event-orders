// Package config reads service configuration from environment variables.
// Every value has an explicit default suited to local development, and all
// parsing errors are reported together at startup.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Loader reads typed values from the environment and accumulates errors so
// that a misconfigured service reports every problem at once.
type Loader struct {
	lookup func(string) (string, bool)
	errs   []error
}

// NewLoader returns a Loader backed by the process environment.
func NewLoader() *Loader { return &Loader{lookup: os.LookupEnv} }

// NewLoaderFromMap returns a Loader backed by a map, for tests.
func NewLoaderFromMap(env map[string]string) *Loader {
	return &Loader{lookup: func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}}
}

// Err returns every error met so far, joined.
func (l *Loader) Err() error { return errors.Join(l.errs...) }

// Invalid records a validation error for key.
func (l *Loader) Invalid(key string, err error) { l.fail(key, err) }

func (l *Loader) fail(key string, err error) {
	l.errs = append(l.errs, fmt.Errorf("%s: %w", key, err))
}

func (l *Loader) get(key string) (string, bool) {
	v, ok := l.lookup(key)
	if !ok || strings.TrimSpace(v) == "" {
		return "", false
	}
	return strings.TrimSpace(v), true
}

// String returns the value of key, or def when unset.
func (l *Loader) String(key, def string) string {
	if v, ok := l.get(key); ok {
		return v
	}
	return def
}

// Required returns the value of key and records an error when unset.
func (l *Loader) Required(key string) string {
	v, ok := l.get(key)
	if !ok {
		l.fail(key, errors.New("required but not set"))
	}
	return v
}

// List returns a comma-separated value as a slice, or def when unset.
func (l *Loader) List(key string, def []string) []string {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	var out []string
	for item := range strings.SplitSeq(v, ",") {
		if item = strings.TrimSpace(item); item != "" {
			out = append(out, item)
		}
	}
	return out
}

// Int returns key as an integer, or def when unset.
func (l *Loader) Int(key string, def int) int {
	return parse(l, key, def, strconv.Atoi)
}

// Float returns key as a float, or def when unset.
func (l *Loader) Float(key string, def float64) float64 {
	return parse(l, key, def, func(s string) (float64, error) { return strconv.ParseFloat(s, 64) })
}

// Bool returns key as a boolean, or def when unset.
func (l *Loader) Bool(key string, def bool) bool {
	return parse(l, key, def, strconv.ParseBool)
}

// Duration returns key as a duration (e.g. "250ms"), or def when unset.
func (l *Loader) Duration(key string, def time.Duration) time.Duration {
	return parse(l, key, def, time.ParseDuration)
}

// LogLevel returns key as a slog level (debug, info, warn, error).
func (l *Loader) LogLevel(key string, def slog.Level) slog.Level {
	return parse(l, key, def, func(s string) (slog.Level, error) {
		var level slog.Level
		err := level.UnmarshalText([]byte(s))
		return level, err
	})
}

func parse[T any](l *Loader, key string, def T, fn func(string) (T, error)) T {
	v, ok := l.get(key)
	if !ok {
		return def
	}
	parsed, err := fn(v)
	if err != nil {
		l.fail(key, err)
		return def
	}
	return parsed
}

// Common holds the settings shared by every service.
type Common struct {
	ServiceName  string
	LogLevel     slog.Level
	HTTPAddr     string
	DatabaseURL  string
	KafkaBrokers []string
	// OTLPEndpoint is the OTLP/HTTP traces endpoint; tracing export is
	// disabled when empty.
	OTLPEndpoint string

	// EnsureTopics creates missing topics at startup. Convenient locally;
	// disabled where topics are provisioned by the platform team.
	EnsureTopics    bool
	TopicPartitions int

	ConsumerMaxAttempts int
	ConsumerBackoffBase time.Duration
	ConsumerBackoffMax  time.Duration

	OutboxPollInterval time.Duration
	OutboxBatchSize    int

	ShutdownTimeout time.Duration
}

// LoadCommon reads the shared settings.
func LoadCommon(l *Loader, serviceName string) Common {
	c := Common{
		ServiceName:         l.String("SERVICE_NAME", serviceName),
		LogLevel:            l.LogLevel("LOG_LEVEL", slog.LevelInfo),
		HTTPAddr:            l.String("HTTP_ADDR", ":8080"),
		DatabaseURL:         l.Required("DATABASE_URL"),
		KafkaBrokers:        l.List("KAFKA_BROKERS", []string{"localhost:9092"}),
		OTLPEndpoint:        l.String("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		EnsureTopics:        l.Bool("KAFKA_ENSURE_TOPICS", false),
		TopicPartitions:     l.Int("KAFKA_TOPIC_PARTITIONS", 3),
		ConsumerMaxAttempts: l.Int("CONSUMER_MAX_ATTEMPTS", 5),
		ConsumerBackoffBase: l.Duration("CONSUMER_BACKOFF_BASE", 200*time.Millisecond),
		ConsumerBackoffMax:  l.Duration("CONSUMER_BACKOFF_MAX", 5*time.Second),
		OutboxPollInterval:  l.Duration("OUTBOX_POLL_INTERVAL", 250*time.Millisecond),
		OutboxBatchSize:     l.Int("OUTBOX_BATCH_SIZE", 100),
		ShutdownTimeout:     l.Duration("SHUTDOWN_TIMEOUT", 15*time.Second),
	}
	if c.ConsumerMaxAttempts < 1 {
		l.fail("CONSUMER_MAX_ATTEMPTS", errors.New("must be at least 1"))
	}
	if c.OutboxBatchSize < 1 {
		l.fail("OUTBOX_BATCH_SIZE", errors.New("must be at least 1"))
	}
	if c.TopicPartitions < 1 {
		l.fail("KAFKA_TOPIC_PARTITIONS", errors.New("must be at least 1"))
	}
	return c
}
