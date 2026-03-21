# FlowQ

FlowQ is a distributed job queue built in Go using NATS JetStream as the message broker and gRPC/protobuf for the API layer. It handles concurrent job dispatch, at-least-once delivery, and graceful worker shutdown.

## Architecture

The system has three components:

- **gRPC server** — accepts `Enqueue` requests over a protobuf-defined API and publishes jobs to NATS JetStream
- **NATS JetStream** — provides durable, persistent message delivery with explicit ack/nak semantics
- **Workers** — subscribe to the job stream, process messages, and ack on success or nak on failure

```
Client → gRPC Server → NATS JetStream → Worker(s)
```

Jobs are published to a durable stream (`JOBS`) with a persistent consumer, so unprocessed jobs survive worker restarts.

## Key Features

- **gRPC + protobuf API** — strongly typed job schema with `Enqueue` and `GetStatus` RPCs
- **NATS JetStream transport** — durable streams with explicit ack policy; unacked messages are redelivered
- **At-least-once delivery** — workers nak on decode failure; jobs are retried automatically
- **Graceful shutdown** — signal context propagation ensures in-flight jobs finish before workers exit
- **Concurrent workers** — multiple worker instances can consume from the same durable consumer safely

## Tech Stack

- Go
- NATS JetStream
- gRPC / Protocol Buffers
- Docker

## Running Locally

```bash
# Start NATS
docker compose up -d

# Start the gRPC server
go run cmd/server/main.go

# Start a worker
go run cmd/worker/main.go
```

## Proto API

```protobuf
service JobService {
  rpc Enqueue(EnqueueRequest) returns (EnqueueResponse);
  rpc GetStatus(GetStatusRequest) returns (GetStatusResponse);
}
```

## Planned Improvements

- Retry backoff with exponential delay
- Dead-letter queue for exhausted jobs
- Prometheus metrics and structured logging
- Pluggable storage backends
