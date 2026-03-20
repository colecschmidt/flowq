package broker

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamName = "JOBS"
	Subject    = "jobs.enqueue"
)

type NATSBroker struct {
	nc *nats.Conn
	js jetstream.JetStream
}

func New(url string) (*NATSBroker, error) {
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("jetstream init: %w", err)
	}

	return &NATSBroker{nc: nc, js: js}, nil
}

func (b *NATSBroker) Close() {
	b.nc.Close()
}

func (b *NATSBroker) Publish(ctx context.Context, req interface{ GetType() string; GetPayload() []byte }) error {
	data := fmt.Sprintf(`{"type":"%s","payload":%s}`, req.GetType(), req.GetPayload())
	_, err := b.js.Publish(ctx, Subject, []byte(data))
	return err
}

func (b *NATSBroker) Subscribe(ctx context.Context) (jetstream.MessagesContext, error) {
	stream, err := b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     StreamName,
		Subjects: []string{Subject},
	})
	if err != nil {
		return nil, fmt.Errorf("create stream: %w", err)
	}

	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:   "worker",
		AckPolicy: jetstream.AckExplicitPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}

	return cons.Messages()
}
