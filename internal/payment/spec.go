package payment

import (
	"errors"
	"time"

	"github.com/Oualid-coder/go-event-orders/internal/app"
	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/platform/config"
	"github.com/Oualid-coder/go-event-orders/migrations"
)

// ConsumerGroup is the Kafka consumer group of the payment service.
const ConsumerGroup = "payment-service"

// Spec reads the PSP simulation settings and describes the payment service
// to the shared runtime.
func Spec(l *config.Loader) app.Spec {
	psp := SimulatedPSP{
		FailureRate: l.Float("PSP_FAILURE_RATE", 0.1),
		MinLatency:  l.Duration("PSP_MIN_LATENCY", 50*time.Millisecond),
		MaxLatency:  l.Duration("PSP_MAX_LATENCY", 300*time.Millisecond),
	}
	if psp.FailureRate < 0 || psp.FailureRate > 1 {
		l.Invalid("PSP_FAILURE_RATE", errors.New("must be between 0 and 1"))
	}
	return SpecWithPSP(psp)
}

// SpecWithPSP describes the payment service with a given provider.
func SpecWithPSP(psp PSP) app.Spec {
	return app.Spec{
		Migrations:    migrations.Payment(),
		ConsumerGroup: ConsumerGroup,
		Topics:        []string{events.TypeOrderCreated.Topic()},
		Build: func(deps app.Deps) app.Components {
			return app.Components{Handler: NewHandler(deps.Pool, psp, deps.Logger).Handle}
		},
	}
}
