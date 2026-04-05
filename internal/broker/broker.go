package broker

import "context"

// Message represents a job message received from the broker.
type Message interface {
	Data() []byte
	Ack() error
	Nak() error
}

// Broker is the interface implemented by both NATS and Kafka backends.
type Broker interface {
	// Publish enqueues a job message.
	Publish(ctx context.Context, jobType string, payload []byte) error
	// Subscribe returns a channel of incoming messages.
	Subscribe(ctx context.Context) (<-chan Message, error)
	// Close shuts down the broker connection.
	Close() error
}
