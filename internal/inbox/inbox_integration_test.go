//go:build integration

package inbox_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/inbox"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, false, func(i *testutil.Infra) { infra = i })
}

func TestProcessRunsEffectOncePerEvent(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	eventID := uuid.New()
	calls := 0
	effect := func(context.Context, pgx.Tx) error { calls++; return nil }

	processed, err := inbox.Process(t.Context(), pool, eventID, effect)
	require.NoError(t, err)
	assert.True(t, processed)

	for range 2 {
		processed, err = inbox.Process(t.Context(), pool, eventID, effect)
		require.NoError(t, err)
		assert.False(t, processed, "a replayed event must be skipped")
	}
	assert.Equal(t, 1, calls)

	seen, err := inbox.Seen(t.Context(), pool, eventID)
	require.NoError(t, err)
	assert.True(t, seen)
}

func TestProcessFailedEffectLeavesEventRetryable(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	eventID := uuid.New()

	_, err := inbox.Process(t.Context(), pool, eventID, func(context.Context, pgx.Tx) error {
		return errors.New("effect failed")
	})
	require.Error(t, err)

	seen, err := inbox.Seen(t.Context(), pool, eventID)
	require.NoError(t, err)
	assert.False(t, seen, "the claim must be rolled back with the failed effect")

	processed, err := inbox.Process(t.Context(), pool, eventID, func(context.Context, pgx.Tx) error { return nil })
	require.NoError(t, err)
	assert.True(t, processed, "the retry must run the effect")
}

func TestProcessConcurrentDeliveriesRunEffectOnce(t *testing.T) {
	pool, _ := infra.NewDatabase(t, migrations.Activation())
	eventID := uuid.New()

	var calls atomic.Int32
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			_, err := inbox.Process(context.Background(), pool, eventID, func(context.Context, pgx.Tx) error {
				calls.Add(1)
				return nil
			})
			assert.NoError(t, err)
		})
	}
	wg.Wait()

	assert.Equal(t, int32(1), calls.Load())
}
