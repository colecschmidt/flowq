package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/colecschmidt/flowq/internal/broker"
)

type jobMessage struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func main() {
	b, err := newBroker()
	if err != nil {
		log.Fatalf("broker init: %v", err)
	}
	defer b.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	msgs, err := b.Subscribe(ctx)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	log.Printf("worker listening for jobs (broker: %s)...", os.Getenv("BROKER"))
	for msg := range msgs {
		var j jobMessage
		if err := json.Unmarshal(msg.Data(), &j); err != nil {
			log.Printf("decode error: %v — naking", err)
			msg.Nak()
			continue
		}
		log.Printf("processing job type=%s", j.Type)
		msg.Ack()
	}

	log.Println("worker shut down")
}

// newBroker mirrors the same factory logic as the server.
func newBroker() (broker.Broker, error) {
	switch strings.ToLower(os.Getenv("BROKER")) {
	case "kafka":
		addrs := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
		if len(addrs) == 0 || addrs[0] == "" {
			addrs = []string{"localhost:9092"}
		}
		log.Printf("using Kafka broker at %v", addrs)
		return broker.NewKafka(addrs)
	default:
		url := os.Getenv("NATS_URL")
		if url == "" {
			url = "nats://localhost:4222"
		}
		log.Printf("using NATS broker at %s", url)
		return broker.NewNATS(url)
	}
}
