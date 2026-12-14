package logging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/platform/logging"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoggerAddsCorrelationIDs(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.New(&buf, slog.LevelInfo, "order-service")
	orderID, eventID := uuid.New(), uuid.New()

	ctx := logging.WithEvent(context.Background(), orderID, eventID)
	logger.With("component", "test").InfoContext(ctx, "handled")

	var line map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &line))
	assert.Equal(t, "order-service", line["service"])
	assert.Equal(t, "test", line["component"])
	assert.Equal(t, orderID.String(), line["order_id"])
	assert.Equal(t, eventID.String(), line["event_id"])
}

func TestLoggerWithOrderOnly(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.New(&buf, slog.LevelInfo, "svc")
	orderID := uuid.New()

	logger.InfoContext(logging.WithOrder(context.Background(), orderID), "created")

	var line map[string]any
	require.NoError(t, json.Unmarshal(buf.Bytes(), &line))
	assert.Equal(t, orderID.String(), line["order_id"])
	assert.NotContains(t, line, "event_id")
}

func TestLoggerRespectsLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := logging.New(&buf, slog.LevelWarn, "svc")
	logger.InfoContext(context.Background(), "ignored")
	assert.Zero(t, buf.Len())
}
