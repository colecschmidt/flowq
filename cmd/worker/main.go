package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/colecschmidt/flowq/internal/broker"
)

type jobMessage struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func main() {
	natsURL := os.Getenv("NATS_URL")
	if natsURL == "" {
		natsURL = "nats://localhost:4222"
	}

	b, err := broker.New(natsURL)
	if err != nil {
		log.Fatalf("broker init: %v", err)
	}
	defer b.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cons, err := b.Subscribe(ctx)
	if err != nil {
		log.Fatalf("subscribe: %v", err)
	}

	log.Println("worker listening for jobs...")
	for {
		select {
		case <-ctx.Done():
			log.Println("worker shutting down")
			return
		default:
			msg, err := cons.Next()
			if err == jetstream.ErrMsgIteratorClosed {
				return
			}
			if err != nil {
				continue
			}
			var j jobMessage
			if err := json.Unmarshal(msg.Data(), &j); err != nil {
				log.Printf("decode error: %v", err)
				msg.Nak()
				continue
			}
			log.Printf("processing job type=%s", j.Type)
			msg.Ack()
		}
	}
}
