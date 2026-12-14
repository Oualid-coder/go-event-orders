package config_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/platform/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadCommonDefaults(t *testing.T) {
	l := config.NewLoaderFromMap(map[string]string{"DATABASE_URL": "postgres://db"})
	c := config.LoadCommon(l, "order-service")

	require.NoError(t, l.Err())
	assert.Equal(t, "order-service", c.ServiceName)
	assert.Equal(t, []string{"localhost:9092"}, c.KafkaBrokers)
	assert.Equal(t, 5, c.ConsumerMaxAttempts)
	assert.Equal(t, slog.LevelInfo, c.LogLevel)
	assert.False(t, c.EnsureTopics)
}

func TestLoadCommonOverrides(t *testing.T) {
	l := config.NewLoaderFromMap(map[string]string{
		"DATABASE_URL":          "postgres://db",
		"KAFKA_BROKERS":         "a:9092, b:9092,",
		"CONSUMER_MAX_ATTEMPTS": "3",
		"CONSUMER_BACKOFF_BASE": "10ms",
		"KAFKA_ENSURE_TOPICS":   "true",
		"LOG_LEVEL":             "debug",
	})
	c := config.LoadCommon(l, "x")

	require.NoError(t, l.Err())
	assert.Equal(t, []string{"a:9092", "b:9092"}, c.KafkaBrokers)
	assert.Equal(t, 3, c.ConsumerMaxAttempts)
	assert.Equal(t, 10*time.Millisecond, c.ConsumerBackoffBase)
	assert.True(t, c.EnsureTopics)
	assert.Equal(t, slog.LevelDebug, c.LogLevel)
}

func TestLoaderReportsAllErrors(t *testing.T) {
	l := config.NewLoaderFromMap(map[string]string{
		"CONSUMER_MAX_ATTEMPTS": "many",
		"OUTBOX_POLL_INTERVAL":  "soon",
	})
	config.LoadCommon(l, "x")

	err := l.Err()
	require.Error(t, err)
	assert.ErrorContains(t, err, "DATABASE_URL")
	assert.ErrorContains(t, err, "CONSUMER_MAX_ATTEMPTS")
	assert.ErrorContains(t, err, "OUTBOX_POLL_INTERVAL")
}

func TestLoaderRejectsOutOfRangeValues(t *testing.T) {
	l := config.NewLoaderFromMap(map[string]string{
		"DATABASE_URL":          "postgres://db",
		"CONSUMER_MAX_ATTEMPTS": "0",
	})
	config.LoadCommon(l, "x")
	assert.ErrorContains(t, l.Err(), "must be at least 1")
}

func TestFloat(t *testing.T) {
	l := config.NewLoaderFromMap(map[string]string{"RATE": "0.25"})
	assert.InDelta(t, 0.25, l.Float("RATE", 0), 1e-9)
	assert.InDelta(t, 0.5, l.Float("MISSING", 0.5), 1e-9)
	require.NoError(t, l.Err())
}
