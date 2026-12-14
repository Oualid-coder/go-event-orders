// Command order-service runs the order service.
package main

import (
	"os"

	"github.com/Oualid-coder/go-event-orders/internal/app"
	"github.com/Oualid-coder/go-event-orders/internal/order"
)

func main() {
	os.Exit(app.Main("order-service", order.Spec))
}
