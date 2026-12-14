// Command activation-service runs the activation service.
package main

import (
	"os"

	"github.com/OWNER/go-event-orders/internal/activation"
	"github.com/OWNER/go-event-orders/internal/app"
)

func main() {
	os.Exit(app.Main("activation-service", activation.Spec))
}
