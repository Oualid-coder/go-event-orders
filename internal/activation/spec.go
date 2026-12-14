package activation

import (
	"github.com/Oualid-coder/go-event-orders/internal/app"
	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/platform/config"
	"github.com/Oualid-coder/go-event-orders/migrations"
)

// ConsumerGroup is the Kafka consumer group of the activation service.
const ConsumerGroup = "activation-service"

// Spec describes the activation service to the shared runtime.
func Spec(*config.Loader) app.Spec {
	return app.Spec{
		Migrations:    migrations.Activation(),
		ConsumerGroup: ConsumerGroup,
		Topics:        []string{events.TypePaymentSucceeded.Topic()},
		Build: func(deps app.Deps) app.Components {
			return app.Components{Handler: NewHandler(deps.Pool, deps.Logger).Handle}
		},
	}
}
