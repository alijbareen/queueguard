<img src="docs/mark.svg" alt="" width="68">

# QueueGuard

[![CI](https://github.com/alijbareen/queueguard/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/alijbareen/queueguard/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/alijbareen/queueguard.svg)](https://pkg.go.dev/github.com/alijbareen/queueguard)

A PostgreSQL background job library and CLI for Go. Trace a job from its first claim through every retry, see when a worker disappeared, and replay the exact revision you inspected.

**Why revision matters.** An operator investigates job 42 at revision 4. A teammate replays it and the job fails again. The state is dead again, but the history has changed. A second replay using revision 4 is rejected. Inspect again before deciding whether to retry.

## Try a failure locally

Use an isolated development database. The demo consumes any eligible job in its schema. With Go 1.25+, Docker Compose and OpenSSL installed, run in one shell from a fresh clone.

```sh
git clone https://github.com/alijbareen/queueguard.git
cd queueguard
export PGPASSWORD="$(openssl rand -hex 16)"
docker compose up -d --wait
export DATABASE_URL='postgres://postgres@127.0.0.1:5449/queueguard?sslmode=disable'
go build -o ./queueguard ./cmd/queueguard
./queueguard migrate
DEMO_FAIL=1 go run ./examples/demo
./queueguard dead-letter list
./queueguard jobs inspect 1
```

On a fresh database, job 1 has four events. The first failure includes the scheduled retry time. The second exhausts the budget. Check whether the downstream action already happened before replaying.

```sh
./queueguard dead-letter replay 1 4
go run ./examples/demo 1
./queueguard jobs inspect 1
./queueguard stats
docker compose down -v
unset PGPASSWORD DATABASE_URL
```

Passing the replayed ID runs the worker without enqueueing a second job. Verify that the original job is now done. The final command for Compose removes local database volumes. Use the ID and revision from your own inspection if they differ.

## Install

```sh
go get github.com/alijbareen/queueguard@v0.1.0
go install github.com/alijbareen/queueguard/cmd/queueguard@v0.1.0
```

Supply DATABASE_URL through the environment. Use verified TLS for remote databases. QueueGuard registers the postgres driver from lib/pq. Apply migrations once per schema with `queueguard migrate` before starting workers.

```go
// db is an open *sql.DB. Import github.com/alijbareen/queueguard.
q := queueguard.Queue{DB: db}
id, err := q.Enqueue(ctx, "invoice", invoiceID, queueguard.Options{
    Key: fmt.Sprintf("invoice:%d", invoiceID), MaxAttempts: 4,
})
if err != nil { return err }
slog.Info("queued", "id", id)
```

For an atomic business write and enqueue, call `queueguard.EnqueueTx(ctx, tx, kind, value, opts)` in the same transaction. Roll back on either error. Workers only see committed rows.

```go
// Pass a signal.NotifyContext context to drain on SIGTERM.
return q.Run(ctx, queueguard.Config{Concurrency: 8, Worker: hostname},
    func(ctx context.Context, j queueguard.Job) error {
        if j.Kind != "invoice" { return fmt.Errorf("unknown kind %q", j.Kind) }
        var id int64
        if err := json.Unmarshal(j.Payload, &id); err != nil { return err }
        return sendInvoice(ctx, id, strconv.FormatInt(j.ID, 10))
    })
```

Here sendInvoice is application code that passes the last argument as a downstream idempotency key. See the [runnable demo](examples/demo/main.go). Mount `http.HandlerFunc(q.Metrics)` privately for Prometheus gauges such as `queueguard_jobs{state="dead"}`.

## Operations

| Command after queueguard | Behavior |
|---|---|
| migrate / stats | Apply embedded schema / count nonempty states |
| jobs list [STATE] | Newest 100 jobs, payload omitted |
| jobs inspect ID | Consistent JSON snapshot and event history |
| jobs retry ID REVISION | Make a pending retry due now, keeping the budget |
| jobs cancel ID REVISION | Fence a queued or running job |
| dead-letter list | Newest 100 dead jobs |
| dead-letter replay ID REVISION | Reset a dead job's budget and retain its ID and history |

A nonzero exit means the command failed or its outcome is uncertain. Inspect before repeating a mutation. Error text and panic values are persisted up to 2 KiB. Keep sensitive data out of errors and worker labels.

## Architecture

```mermaid
flowchart LR
  App -->|enqueue in SQL transaction| PG[(PostgreSQL)]
  Workers -->|claim and commit| PG
  Workers -->|outside transaction| Handler
  Handler -->|result| Workers
  Workers -->|fenced update + event| PG
  CLI <-->|inspect or act by revision| PG
```

```mermaid
stateDiagram-v2
  [*] --> queued
  queued --> running: due and claimed
  running --> done: acknowledged
  running --> queued: failure or expired lease with budget
  running --> dead: budget exhausted
  dead --> queued: replay
  queued --> canceled: cancel
  running --> canceled: cancel
```

Workers recover one expired lease before looking for ready work. SELECT FOR UPDATE SKIP LOCKED lets other workers skip contended rows. Each transition increments revision and inserts one event under the same lock. The claim transaction ends before handler execution. [Lease design](docs/adr/001-claims.md) · [Replay design](docs/adr/002-history.md)

## Delivery contract

- At-least-once processing with a finite claim budget. A crash after a side effect and before acknowledgment can duplicate the effect. Repeated crashes before handler entry can exhaust all claims. Recovery requires active workers and an available database.
- A nonempty key deduplicates per kind for the lifetime of the row, including completed jobs. First payload wins. Use a unique business constraint or idempotent downstream API for effects.
- Lease length is Timeout plus 30 seconds, measured by PostgreSQL. No heartbeat. A stale worker cannot settle a newer revision. Cancellation fences the result but cannot interrupt an external operation. Run cancellation stops polling and drains claimed jobs. Handlers must honor their own context deadlines.
- One shared queue per schema. Every worker must handle all kinds. Priority can starve lower-ranked jobs. No FIFO guarantee under contention. No automatic pruning. History and metrics scans grow with retained rows.

## Configuration

| Field | Default | Meaning |
|---|---|---|
| Config.Concurrency | 1 | Goroutines per Run |
| Poll | 250 ms | Delay after empty polls or database errors |
| Timeout | 1 min | Cooperative handler deadline, 1 ms to 24 h |
| Backoff / MaxBackoff | 1 s / 1 h | Double per failure to cap, sample uniformly from upper half. Minimum base 1 ms, maximum cap 30 days |
| Worker / Logger | empty / slog.Default() | Event attribution and process logs |
| Options.At / Priority | now / 0 | Earliest start and rank, higher first |
| MaxAttempts / Key | 5 / empty | Total claims per cycle and optional deduplication key |

## Choosing a queue

[River](https://riverqueue.com/docs) offers transactional enqueueing, unique jobs and a web UI. [Asynq](https://github.com/hibiken/asynq) and [gocraft/work](https://github.com/gocraft/work) use Redis. QueueGuard targets teams that already run PostgreSQL and want a small SQL-backed history and revision-checked CLI. Evaluate mature alternatives if you need multiple queues or a dashboard.

## Measurements

Serial autocommit inserts of the JSON string "hello" into a fresh schema, PostgreSQL 14.23 over a Unix socket, Apple M3 Pro, darwin/arm64, Go 1.26.12. Three local BenchmarkEnqueue runs measured **78,417 / 75,714 / 79,860 ns/op**, each at 40 allocations/op. These measure enqueue latency only. Storage, network and durability settings matter. Set TEST_DATABASE_URL to a disposable database and run `make bench`.

## Roadmap

Investigate retention with explicit key expiry, worker lease renewal, and indexed pagination of long histories. [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)
