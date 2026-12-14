// Command order-service runs the order service.
package main

import (
	"os"

	"github.com/OWNER/go-event-orders/internal/app"
	"github.com/OWNER/go-event-orders/internal/order"
)

func main() {
	os.Exit(app.Main("order-service", order.Spec))
}
