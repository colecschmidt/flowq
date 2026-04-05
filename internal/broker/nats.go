package broker

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	natsStreamName = "JOBS"
	natsSubject    = "jobs.enqueue"
)

// NATSBroker implements Broker using NATS JetStream.
type NATSBroker struct {
	nc *nats.Conn
	js jetstream.JetStream
}

// natsMessage wraps a JetStream message to implement the Message interface.
type natsMessage struct {
	msg jetstream.Msg
}

func (m *natsMessage) Data() []byte { return m.msg.Data() }
func (m *natsMessage) Ack() error   { return m.msg.Ack() }
func (m *natsMessage) Nak() error   { return m.msg.Nak() }

// NewNATS creates a new NATS JetStream broker.
func NewNATS(url string) (*NATSBroker, error) {
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("nats connect: %w", err)
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("jetstream init: %w", err)
	}

	return &NATSBroker{nc: nc, js: js}, nil
}

func (b *NATSBroker) Publish(ctx context.Context, jobType string, payload []byte) error {
	data := fmt.Sprintf(`{"type":%q,"payload":%s}`, jobType, payload)
	_, err := b.js.Publish(ctx, natsSubject, []byte(data))
	return err
}

func (b *NATSBroker) Subscribe(ctx context.Context) (<-chan Message, error) {
	stream, err := b.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:     natsStreamName,
		Subjects: []string{natsSubject},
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

	msgCtx, err := cons.Messages()
	if err != nil {
		return nil, fmt.Errorf("messages iterator: %w", err)
	}

	ch := make(chan Message)
	go func() {
		defer close(ch)
		for {
			msg, err := msgCtx.Next()
			if err != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case ch <- &natsMessage{msg: msg}:
			}
		}
	}()

	return ch, nil
}

func (b *NATSBroker) Close() error {
	b.nc.Close()
	return nil
}
