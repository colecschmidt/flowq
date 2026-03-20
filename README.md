# FlowQ

FlowQ is a distributed job queue built in Go, designed to explore concurrency, reliability, and database-backed work coordination.

## Overview

FlowQ provides a simple, reliable system for processing background jobs using PostgreSQL as the coordination layer. It focuses on correctness, concurrency safety, and efficient job reservation using database primitives.

This project was built to better understand how production systems handle:
- concurrent job processing
- fault tolerance and retries
- coordination across workers
- database-backed queue semantics

## Key Features

- **Concurrent Workers**  
  Multiple workers safely process jobs in parallel without duplication.

- **PostgreSQL-backed Queue**  
  Uses transactional guarantees and `SELECT ... FOR UPDATE SKIP LOCKED` to coordinate job reservation.

- **At-least-once Processing**  
  Jobs are retried on failure, ensuring reliable execution.

- **Graceful Failure Handling**  
  Designed to handle worker crashes and partial failures.

- **Simple API**  
  Minimal interface for enqueueing and processing jobs.

## Architecture

FlowQ uses PostgreSQL as the source of truth for job state. Workers poll for available jobs and atomically reserve them using row-level locking.

This approach avoids the need for external brokers while still enabling:
- safe concurrency
- horizontal scaling of workers
- predictable job execution semantics

## Example Flow

1. A job is inserted into the database.
2. Workers poll for available jobs.
3. A worker reserves a job using `SKIP LOCKED`.
4. The job is processed.
5. On success, the job is marked complete. On failure, it is retried.

## Tech Stack

- Go (Golang)
- PostgreSQL
- SQL transactions for coordination

## Why I Built This

I built FlowQ to deepen my understanding of distributed systems fundamentals, particularly:
- concurrency control
- failure handling
- work distribution
- system reliability

It serves as a simplified model of patterns used in production systems such as background job processors and task queues.

## Future Improvements

- Backoff strategies for retries
- Dead-letter queues
- Observability (metrics, tracing)
- Distributed scheduling
- Pluggable storage backends

## Running Locally

```bash
# start postgres
docker run -p 5432:5432 postgres

# run worker
go run main.go

# 🧠 Why this works (important)

This combo does 3 key things:

### 1. Positions you as an **infra-minded builder**
Not just “new grad”

### 2. Aligns directly with Tailscale
- Go ✅  
- distributed systems ✅  
- coordination / control plane thinking ✅  

### 3. Makes your project sound like:
> “junior engineer thinking like a systems engineer”

---

# ⚡ Final advice (important)

Submit this even if you feel underqualified.

This is:
- ❌ not guaranteed  
- ✅ but a *high-signal application*

---

# If you want next step
I can:
- tighten your resume specifically for Tailscale  
- help you prep if they actually respond  
- or help you add **1–2 more bullets to FlowQ that make it even stronger**

You’re doing the right things—this is how people break into infra roles.
