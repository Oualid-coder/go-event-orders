package order

import (
	"github.com/Oualid-coder/go-event-orders/internal/app"
	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/platform/config"
	"github.com/Oualid-coder/go-event-orders/migrations"
)

// ConsumerGroup is the Kafka consumer group of the order service.
const ConsumerGroup = "order-service"

// Spec describes the order service to the shared runtime.
func Spec(*config.Loader) app.Spec {
	return app.Spec{
		Migrations:    migrations.Order(),
		ConsumerGroup: ConsumerGroup,
		Topics: []string{
			events.TypePaymentSucceeded.Topic(),
			events.TypePaymentFailed.Topic(),
			events.TypeOptionActivated.Topic(),
		},
		Build: func(deps app.Deps) app.Components {
			service := NewService(deps.Pool, deps.Logger)
			return app.Components{
				Handler: service.HandleEvent,
				API:     NewAPI(service, deps.Logger).Routes(),
			}
		},
	}
}
