// Command replay-dlq republishes the messages of a dead-letter topic to the
// topic they came from, once the cause of their failure has been fixed.
//
//	replay-dlq -topic payment.succeeded [-limit 100] [-brokers host:9092]
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Oualid-coder/go-event-orders/internal/events"
	"github.com/Oualid-coder/go-event-orders/internal/kafka"
)

func main() {
	os.Exit(run())
}

func run() int {
	defaultBrokers := os.Getenv("KAFKA_BROKERS")
	if defaultBrokers == "" {
		defaultBrokers = "localhost:9092"
	}
	topic := flag.String("topic", "", "source topic whose dead-letter topic (<topic>.dlq) is replayed (required)")
	brokers := flag.String("brokers", defaultBrokers, "comma-separated Kafka brokers (default from KAFKA_BROKERS)")
	limit := flag.Int("limit", 0, "maximum number of messages to replay (0 = all)")
	flag.Parse()

	if *topic == "" || *limit < 0 {
		flag.Usage()
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	replayed, err := kafka.ReplayDLQ(ctx, strings.Split(*brokers, ","), *topic, *limit)
	if err != nil {
		fmt.Fprintf(os.Stderr, "replay-dlq: %d message(s) replayed before failure: %v\n", replayed, err)
		return 1
	}
	fmt.Printf("replay-dlq: %d message(s) replayed from %s to %s\n", replayed, events.DLQTopic(*topic), *topic)
	return 0
}
