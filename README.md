# FlowQ

FlowQ is a distributed job queue with a pluggable broker backend. It exposes a **gRPC/protobuf API** and supports two messaging backends — **NATS JetStream** and **Apache Kafka** — selectable at runtime via the `BROKER` environment variable.

## Architecture

```
Client → gRPC Server → [ NATS JetStream | Kafka ] → Worker(s)
```

Three components:

- **gRPC server** — accepts `Enqueue` requests over a protobuf-defined API and publishes to the active broker
- **Broker layer** — abstracted behind a common `Broker` interface; swap backends without touching business logic
- **Workers** — subscribe to the job stream, process messages, and ack on success or nak on failure

## Broker Backends

### NATS JetStream (default)
- Durable streams with persistent consumer and explicit ack/nak semantics
- At-least-once delivery: unacked messages are automatically redelivered
- Consumer group via durable consumer name — multiple workers share the load safely

### Apache Kafka
- Durable log-based delivery with consumer group offset tracking
- At-least-once delivery: offsets only committed on explicit `Ack()`, so unprocessed messages are redelivered on restart
- Job type used as message key — routes same job types to the same partition for ordering guarantees
- `RequireAll` acks on the writer side for strongest durability

The two backends implement the same `Broker` interface:

```go
type Broker interface {
    Publish(ctx context.Context, jobType string, payload []byte) error
    Subscribe(ctx context.Context) (<-chan Message, error)
    Close() error
}
```

## Running Locally

### NATS mode (default)
```bash
BROKER=nats docker compose up nats server-nats worker-nats
```

### Kafka mode
```bash
BROKER=kafka docker compose up zookeeper kafka server-kafka worker-kafka
```

### Without Docker
```bash
# Start dependencies
docker compose up nats        # or: docker compose up zookeeper kafka

# Run server
BROKER=nats NATS_URL=nats://localhost:4222 go run cmd/server/main.go
# or:
BROKER=kafka KAFKA_BROKERS=localhost:9092 go run cmd/server/main.go

# Run worker
BROKER=nats go run cmd/worker/main.go
# or:
BROKER=kafka KAFKA_BROKERS=localhost:9092 go run cmd/worker/main.go
```

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `BROKER` | `nats` | Broker backend: `nats` or `kafka` |
| `NATS_URL` | `nats://localhost:4222` | NATS server URL (NATS mode) |
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated Kafka broker list |

## Proto API

```protobuf
service JobService {
  rpc Enqueue(EnqueueRequest) returns (EnqueueResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
}
```

## Tech Stack

- Go
- NATS JetStream
- Apache Kafka (via `segmentio/kafka-go`)
- gRPC / Protocol Buffers
- Docker / Docker Compose
