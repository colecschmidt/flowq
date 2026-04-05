package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

const (
	kafkaTopic     = "jobs"
	kafkaGroupID   = "flowq-workers"
	kafkaPartition = 0
)

// KafkaBroker implements Broker using Apache Kafka.
type KafkaBroker struct {
	writer *kafka.Writer
	reader *kafka.Reader
}

// kafkaMessage wraps a kafka.Message to implement the Message interface.
// Kafka has no native ack/nak per message — acks are handled by committing
// offsets after processing. We store the reader so we can commit on Ack.
type kafkaMessage struct {
	msg    kafka.Message
	reader *kafka.Reader
}

func (m *kafkaMessage) Data() []byte { return m.msg.Value }

func (m *kafkaMessage) Ack() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return m.reader.CommitMessages(ctx, m.msg)
}

// Nak is a no-op for Kafka — the message will be redelivered on restart
// since we only commit offsets on explicit Ack.
func (m *kafkaMessage) Nak() error { return nil }

// NewKafka creates a new Kafka broker.
// brokers is a comma-separated list of broker addresses, e.g. "localhost:9092".
func NewKafka(brokers []string) (*KafkaBroker, error) {
	// Ensure the topic exists by writing a dummy connection check.
	// kafka-go creates topics automatically if auto.create.topics.enable=true (default).
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  kafkaTopic,
		Balancer:               &kafka.LeastBytes{},
		RequiredAcks:           kafka.RequireAll, // strongest durability guarantee
		AllowAutoTopicCreation: true,
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          kafkaTopic,
		GroupID:        kafkaGroupID,
		MinBytes:       1,
		MaxBytes:       10e6, // 10MB
		CommitInterval: 0,    // manual commit only — ensures at-least-once delivery
		StartOffset:    kafka.FirstOffset,
	})

	return &KafkaBroker{writer: writer, reader: reader}, nil
}

func (b *KafkaBroker) Publish(ctx context.Context, jobType string, payload []byte) error {
	body, err := json.Marshal(map[string]interface{}{
		"type":    jobType,
		"payload": json.RawMessage(payload),
	})
	if err != nil {
		return fmt.Errorf("marshal job: %w", err)
	}

	return b.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(jobType), // route same job types to same partition
		Value: body,
	})
}

func (b *KafkaBroker) Subscribe(ctx context.Context) (<-chan Message, error) {
	ch := make(chan Message)

	go func() {
		defer close(ch)
		for {
			msg, err := b.reader.FetchMessage(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return // context cancelled, clean shutdown
				}
				// transient error — log and retry
				continue
			}

			select {
			case <-ctx.Done():
				return
			case ch <- &kafkaMessage{msg: msg, reader: b.reader}:
			}
		}
	}()

	return ch, nil
}

func (b *KafkaBroker) Close() error {
	readerErr := b.reader.Close()
	writerErr := b.writer.Close()
	if readerErr != nil {
		return readerErr
	}
	return writerErr
}
