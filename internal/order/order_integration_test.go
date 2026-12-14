//go:build integration

package order_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/order"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	testutil.Main(m, false, func(i *testutil.Infra) { infra = i })
}

type fixture struct {
	pool    *pgxpool.Pool
	service *order.Service
	server  *httptest.Server
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	pool, _ := infra.NewDatabase(t, migrations.Order())
	service := order.NewService(pool, testutil.Logger())
	server := httptest.NewServer(order.NewAPI(service, testutil.Logger()).Routes())
	t.Cleanup(server.Close)
	return fixture{pool: pool, service: service, server: server}
}

func orderBody(option string) string {
	return `{"listing_id":"7b0d1f0e-3c1a-4f6e-9a57-1f1f0a3b2c4d","user_id":"0d9a7c56-1b2e-4d3f-8a9b-5c6d7e8f9a0b","option_type":"` + option + `"}`
}

func (f fixture) post(t *testing.T, key, body string) (*http.Response, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, f.server.URL+"/orders", strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Idempotency-Key", key)
	resp, err := f.server.Client().Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp, data
}

func (f fixture) createOrder(t *testing.T) order.Order {
	t.Helper()
	resp, body := f.post(t, uuid.NewString(), orderBody("boost"))
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	var created order.Order
	require.NoError(t, json.Unmarshal(body, &created))
	return created
}

// Proof: the same Idempotency-Key twice creates one order and returns the
// same response.
func TestSameIdempotencyKeyCreatesOneOrderAndReturnsSameResponse(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()

	first, firstBody := f.post(t, key, orderBody("boost"))
	second, secondBody := f.post(t, key, orderBody("boost"))

	assert.Equal(t, http.StatusCreated, first.StatusCode)
	assert.Equal(t, http.StatusCreated, second.StatusCode, "the replay returns the original status")
	assert.Equal(t, string(firstBody), string(secondBody), "the replay returns the original body, byte for byte")
	assert.Empty(t, first.Header.Get("Idempotent-Replayed"))
	assert.Equal(t, "true", second.Header.Get("Idempotent-Replayed"))

	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM orders`))
	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM outbox`), "no second order.created event")
}

func TestReplayReturnsOriginalResponseEvenAfterStatusChanged(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()
	_, firstBody := f.post(t, key, orderBody("urgent"))
	var created order.Order
	require.NoError(t, json.Unmarshal(firstBody, &created))

	paid, err := events.New(events.TypePaymentSucceeded, created.ID, events.PaymentSucceeded{})
	require.NoError(t, err)
	require.NoError(t, f.service.HandleEvent(t.Context(), paid))

	_, secondBody := f.post(t, key, orderBody("urgent"))
	assert.Equal(t, string(firstBody), string(secondBody))
}

func TestConcurrentRequestsWithSameKeyCreateOneOrder(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()

	bodies := make([]string, 20)
	var wg sync.WaitGroup
	for i := range bodies {
		wg.Go(func() {
			resp, body := f.post(t, key, orderBody("boost"))
			assert.Equal(t, http.StatusCreated, resp.StatusCode)
			bodies[i] = string(body)
		})
	}
	wg.Wait()

	for _, body := range bodies {
		assert.Equal(t, bodies[0], body)
	}
	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM orders`))
	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM outbox`))
}

func TestSameKeyWithDifferentBodyIsRejected(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()

	first, _ := f.post(t, key, orderBody("boost"))
	second, body := f.post(t, key, orderBody("urgent"))

	assert.Equal(t, http.StatusCreated, first.StatusCode)
	assert.Equal(t, http.StatusUnprocessableEntity, second.StatusCode)
	assert.Contains(t, string(body), "idempotency key already used")
	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM orders`))
}

func TestDifferentKeysCreateDifferentOrders(t *testing.T) {
	f := newFixture(t)
	a, b := f.createOrder(t), f.createOrder(t)
	assert.NotEqual(t, a.ID, b.ID)
	assert.Equal(t, 2, testutil.Count(t, f.pool, `SELECT count(*) FROM orders`))
}

// The order and its event are written in one transaction (outbox pattern).
func TestCreateWritesOrderAndOutboxEventAtomically(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	assert.Equal(t, order.StatusPending, created.Status)
	assert.Equal(t, int64(499), created.AmountCents)

	var (
		topic, key string
		payload    []byte
	)
	require.NoError(t, f.pool.QueryRow(t.Context(),
		`SELECT topic, partition_key, payload FROM outbox WHERE published_at IS NULL`).Scan(&topic, &key, &payload))
	assert.Equal(t, "order.created", topic)
	assert.Equal(t, created.ID.String(), key, "the partition key is the order ID")

	env, err := events.Decode(payload)
	require.NoError(t, err)
	assert.Equal(t, created.ID, env.OrderID)
	details, err := events.DecodePayload[events.OrderCreated](env)
	require.NoError(t, err)
	assert.Equal(t, events.OptionBoost, details.OptionType)
	assert.Equal(t, int64(499), details.AmountCents)
}

func TestGetOrder(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	resp, err := f.server.Client().Get(f.server.URL + "/orders/" + created.ID.String())
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var got order.Order
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	assert.Equal(t, created.ID, got.ID)
	assert.Equal(t, order.StatusPending, got.Status)

	missing, err := f.server.Client().Get(f.server.URL + "/orders/" + uuid.NewString())
	require.NoError(t, err)
	defer missing.Body.Close()
	assert.Equal(t, http.StatusNotFound, missing.StatusCode)
}

func (f fixture) apply(t *testing.T, eventType events.Type, orderID uuid.UUID, payload any) events.Envelope {
	t.Helper()
	env, err := events.New(eventType, orderID, payload)
	require.NoError(t, err)
	require.NoError(t, f.service.HandleEvent(t.Context(), env))
	return env
}

func (f fixture) status(t *testing.T, id uuid.UUID) order.Status {
	t.Helper()
	got, err := f.service.Get(t.Context(), id)
	require.NoError(t, err)
	return got.Status
}

func TestEventsDriveOrderStatus(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	f.apply(t, events.TypePaymentSucceeded, created.ID, events.PaymentSucceeded{})
	assert.Equal(t, order.StatusPaid, f.status(t, created.ID))

	f.apply(t, events.TypeOptionActivated, created.ID, events.OptionActivated{})
	assert.Equal(t, order.StatusActivated, f.status(t, created.ID))
}

func TestPaymentFailedMarksOrderFailedWithReason(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	f.apply(t, events.TypePaymentFailed, created.ID, events.PaymentFailed{Reason: "card_declined"})

	got, err := f.service.Get(t.Context(), created.ID)
	require.NoError(t, err)
	assert.Equal(t, order.StatusFailed, got.Status)
	require.NotNil(t, got.FailureReason)
	assert.Equal(t, "card_declined", *got.FailureReason)
}

// Topics are independent: option.activated may be consumed before
// payment.succeeded. The status must never move backwards.
func TestOutOfOrderEventsNeverMoveStatusBackwards(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	f.apply(t, events.TypeOptionActivated, created.ID, events.OptionActivated{})
	f.apply(t, events.TypePaymentSucceeded, created.ID, events.PaymentSucceeded{})

	assert.Equal(t, order.StatusActivated, f.status(t, created.ID))
}

func TestReplayedEventIsIgnored(t *testing.T) {
	f := newFixture(t)
	created := f.createOrder(t)

	env := f.apply(t, events.TypePaymentSucceeded, created.ID, events.PaymentSucceeded{})
	require.NoError(t, f.service.HandleEvent(t.Context(), env))
	require.NoError(t, f.service.HandleEvent(t.Context(), env))

	assert.Equal(t, order.StatusPaid, f.status(t, created.ID))
	assert.Equal(t, 1, testutil.Count(t, f.pool, `SELECT count(*) FROM processed_events`))
}

func TestUnexpectedEventTypeIsRejected(t *testing.T) {
	f := newFixture(t)
	env, err := events.New(events.TypeOrderCreated, uuid.New(), events.OrderCreated{})
	require.NoError(t, err)
	assert.ErrorContains(t, f.service.HandleEvent(t.Context(), env), "unexpected event type")
}
