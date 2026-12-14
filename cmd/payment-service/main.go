// Command payment-service runs the payment service.
package main

import (
	"os"

	"github.com/OWNER/go-event-orders/internal/app"
	"github.com/OWNER/go-event-orders/internal/payment"
)

func main() {
	os.Exit(app.Main("payment-service", payment.Spec))
}
