//go:build integration

// Package e2e runs the three services in-process against real PostgreSQL
// and Redpanda containers and drives them through the public HTTP API.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/activation"
	"github.com/Oualid-coder/go-event-orders/internal/app"
	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/order"
	"github.com/Oualid-coder/go-event-orders/internal/payment"
	"github.com/Oualid-coder/go-event-orders/internal/platform/config"
	"github.com/Oualid-coder/go-event-orders/internal/testutil"
	"github.com/Oualid-coder/go-event-orders/migrations"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

var infra *testutil.Infra

func TestMain(m *testing.M) {
	// Record spans in-process (no exporter) so that trace propagation can be
	// asserted on the Kafka headers.
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})

	testutil.Main(m, true, func(i *testutil.Infra) { infra = i })
}

// platform is one running instance of the whole system. Every test gets
// fresh databases; consumer groups are unique per test so that tests
// sharing the broker never steal each other's messages.
type platform struct {
	t   *testing.T
	run string

	orderURL                         string
	orderDB, paymentDB, activationDB *pgxpool.Pool
	orderDSN                         string
}

func newPlatform(t *testing.T) *platform {
	t.Helper()
	p := &platform{t: t, run: uuid.NewString()}
	p.orderDB, p.orderDSN = infra.NewDatabase(t, migrations.Order())
	return p
}

func (p *platform) config(t *testing.T, name, dsn string) config.Common {
	t.Helper()
	return config.Common{
		ServiceName:         name,
		HTTPAddr:            freeAddr(t),
		DatabaseURL:         dsn,
		KafkaBrokers:        infra.Brokers,
		EnsureTopics:        true,
		TopicPartitions:     3,
		ConsumerMaxAttempts: 3,
		ConsumerBackoffBase: 10 * time.Millisecond,
		ConsumerBackoffMax:  100 * time.Millisecond,
		OutboxPollInterval:  20 * time.Millisecond,
		OutboxBatchSize:     100,
		ShutdownTimeout:     10 * time.Second,
	}
}

// start runs a service until the returned stop function is called (or the
// test ends). stop waits for the graceful shutdown to complete.
func (p *platform) start(cfg config.Common, spec app.Spec) (stop func()) {
	p.t.Helper()
	spec.ConsumerGroup += "-" + p.run

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- app.Run(ctx, cfg, spec, testutil.Logger().With("service", cfg.ServiceName)) }()

	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-done:
			assert.NoError(p.t, err, "%s must shut down cleanly", cfg.ServiceName)
		case <-time.After(30 * time.Second):
			p.t.Errorf("%s did not shut down in time", cfg.ServiceName)
		}
	}
	p.t.Cleanup(stop)
	return stop
}

func (p *platform) startOrderService() (stop func()) {
	cfg := p.config(p.t, "order-service", p.orderDSN)
	p.orderURL = "http://" + cfg.HTTPAddr
	stop = p.start(cfg, order.Spec(nil))
	waitReady(p.t, p.orderURL)
	return stop
}

func (p *platform) startPaymentService(psp payment.PSP) {
	var dsn string
	p.paymentDB, dsn = infra.NewDatabase(p.t, migrations.Payment())
	cfg := p.config(p.t, "payment-service", dsn)
	p.start(cfg, payment.SpecWithPSP(psp))
	waitReady(p.t, "http://"+cfg.HTTPAddr)
}

func (p *platform) startActivationService() {
	var dsn string
	p.activationDB, dsn = infra.NewDatabase(p.t, migrations.Activation())
	cfg := p.config(p.t, "activation-service", dsn)
	p.start(cfg, activation.Spec(nil))
	waitReady(p.t, "http://"+cfg.HTTPAddr)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

func waitReady(t *testing.T, baseURL string) {
	t.Helper()
	require.Eventually(t, func() bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, baseURL+"/readyz", http.NoBody)
		if err != nil {
			return false
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, 60*time.Second, 50*time.Millisecond, "service at %s never became ready", baseURL)
}

func (p *platform) createOrder(option string) order.Order {
	p.t.Helper()
	body := fmt.Sprintf(`{"listing_id":%q,"user_id":%q,"option_type":%q}`, uuid.NewString(), uuid.NewString(), option)
	req, err := http.NewRequestWithContext(p.t.Context(), http.MethodPost, p.orderURL+"/orders", strings.NewReader(body))
	require.NoError(p.t, err)
	req.Header.Set("Idempotency-Key", uuid.NewString())
	resp, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer resp.Body.Close()
	require.Equal(p.t, http.StatusCreated, resp.StatusCode)

	var created order.Order
	require.NoError(p.t, json.NewDecoder(resp.Body).Decode(&created))
	return created
}

func (p *platform) getOrder(id uuid.UUID) order.Order {
	p.t.Helper()
	req, err := http.NewRequestWithContext(p.t.Context(), http.MethodGet, p.orderURL+"/orders/"+id.String(), http.NoBody)
	require.NoError(p.t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(p.t, err)
	defer resp.Body.Close()
	require.Equal(p.t, http.StatusOK, resp.StatusCode)

	var got order.Order
	require.NoError(p.t, json.NewDecoder(resp.Body).Decode(&got))
	return got
}

func (p *platform) waitForStatus(id uuid.UUID, want order.Status) order.Order {
	p.t.Helper()
	var got order.Order
	require.Eventually(p.t, func() bool {
		got = p.getOrder(id)
		return got.Status == want
	}, 60*time.Second, 50*time.Millisecond, "order %s never reached status %q", id, want)
	return got
}

// fixedPSP is a deterministic payment provider.
type fixedPSP struct{ result payment.ChargeResult }

func (p fixedPSP) Charge(context.Context, payment.ChargeRequest) (payment.ChargeResult, error) {
	return p.result, nil
}

var (
	alwaysApprove = fixedPSP{result: payment.ChargeResult{Approved: true}}
	alwaysDecline = fixedPSP{result: payment.ChargeResult{Reason: "card_declined"}}
)

func eventsOfOrder(orderID uuid.UUID) func(*kgo.Record) bool {
	return func(record *kgo.Record) bool { return string(record.Key) == orderID.String() }
}

// Proof: POST /orders ends with the order activated, across three services
// and four topics.
func TestOrderIsPaidThenActivated(t *testing.T) {
	p := newPlatform(t)
	p.startOrderService()
	p.startPaymentService(alwaysApprove)
	p.startActivationService()

	created := p.createOrder("boost")
	assert.Equal(t, order.StatusPending, created.Status, "the API answers before the payment happens")

	p.waitForStatus(created.ID, order.StatusActivated)

	assert.Equal(t, 1, testutil.Count(t, p.paymentDB,
		`SELECT count(*) FROM payments WHERE order_id = $1 AND status = 'succeeded'`, created.ID))
	assert.Equal(t, 1, testutil.Count(t, p.activationDB,
		`SELECT count(*) FROM listing_options WHERE order_id = $1 AND listing_id = $2 AND option_type = 'boost' AND expires_at > now()`,
		created.ID, created.ListingID))

	// Each step published exactly one event, keyed by the order ID, and
	// the three hops belong to one distributed trace: the one opened by the
	// HTTP request.
	traceIDs := make(map[string]struct{})
	for _, topic := range []string{"order.created", "payment.succeeded", "option.activated"} {
		records := testutil.ReadTopic(t, infra.Brokers, topic, 1, 20*time.Second, eventsOfOrder(created.ID))
		require.Len(t, records, 1, "one %s event for the order", topic)

		// traceparent = version-traceid-spanid-flags
		parts := strings.Split(testutil.Header(records[0], "traceparent"), "-")
		require.Len(t, parts, 4, "%s carries a W3C trace context", topic)
		traceIDs[parts[1]] = struct{}{}
	}
	assert.Len(t, traceIDs, 1, "the order is followed end to end in a single trace")
}

// Proof: a declined payment ends with the order failed and no activation.
func TestDeclinedPaymentFailsOrderWithoutActivation(t *testing.T) {
	p := newPlatform(t)
	p.startOrderService()
	p.startPaymentService(alwaysDecline)
	p.startActivationService()

	created := p.createOrder("urgent")

	failed := p.waitForStatus(created.ID, order.StatusFailed)
	require.NotNil(t, failed.FailureReason)
	assert.Equal(t, "card_declined", *failed.FailureReason)

	// Give a wrongly emitted activation every chance to show up.
	assert.Never(t, func() bool {
		return testutil.Count(t, p.activationDB, `SELECT count(*) FROM listing_options WHERE order_id = $1`, created.ID) > 0
	}, 2*time.Second, 100*time.Millisecond, "a failed payment must not activate anything")
	assert.Equal(t, order.StatusFailed, p.getOrder(created.ID).Status)
	assert.Empty(t, testutil.ReadTopic(t, infra.Brokers, "payment.succeeded", 1, 2*time.Second, eventsOfOrder(created.ID)))
}

// Proof: a crash between the database write and the publication loses
// nothing: the order and its event are committed, the process dies before
// publishing, and the outbox relay publishes the event once restarted.
func TestOutboxRepublishesAfterCrashBetweenCommitAndPublish(t *testing.T) {
	p := newPlatform(t)
	p.startPaymentService(alwaysApprove)
	p.startActivationService()

	// 1. Write the order and its outbox row exactly as POST /orders does,
	// with no relay running: this is the state a crash leaves behind when
	// it hits right after the database commit.
	service := order.NewService(p.orderDB, testutil.Logger())
	response, err := service.Create(t.Context(), order.CreateRequest{
		IdempotencyKey: uuid.NewString(),
		ListingID:      uuid.New(),
		UserID:         uuid.New(),
		OptionType:     events.OptionBoost,
	})
	require.NoError(t, err)
	var created order.Order
	require.NoError(t, json.Unmarshal(response.Body, &created))

	require.Equal(t, 1, testutil.Count(t, p.orderDB, `SELECT count(*) FROM outbox WHERE published_at IS NULL`),
		"the event is durably stored")
	require.Empty(t, testutil.ReadTopic(t, infra.Brokers, "order.created", 1, 2*time.Second, eventsOfOrder(created.ID)),
		"nothing has reached Kafka yet")

	// 2. The service (re)starts: the relay finds the pending row.
	p.startOrderService()

	// 3. The event is published and the order completes: nothing was lost.
	p.waitForStatus(created.ID, order.StatusActivated)
	assert.Zero(t, testutil.Count(t, p.orderDB, `SELECT count(*) FROM outbox WHERE published_at IS NULL`))
	assert.Len(t, testutil.ReadTopic(t, infra.Brokers, "order.created", 1, 20*time.Second, eventsOfOrder(created.ID)), 1)
}

// A service restarted in the middle of the flow resumes from its committed
// offsets and its outbox: every order still completes exactly once.
func TestOrdersCompleteAcrossOrderServiceRestart(t *testing.T) {
	p := newPlatform(t)
	stop := p.startOrderService()
	p.startPaymentService(alwaysApprove)
	p.startActivationService()

	created := make([]order.Order, 0, 10)
	for range 10 {
		created = append(created, p.createOrder("boost"))
	}
	stop() // SIGTERM equivalent, while events are still flowing
	p.startOrderService()

	for _, o := range created {
		p.waitForStatus(o.ID, order.StatusActivated)
		assert.Equal(t, 1, testutil.Count(t, p.activationDB, `SELECT count(*) FROM listing_options WHERE order_id = $1`, o.ID))
		assert.Equal(t, 1, testutil.Count(t, p.paymentDB, `SELECT count(*) FROM payments WHERE order_id = $1`, o.ID))
	}
}
