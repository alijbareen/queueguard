<img src="docs/mark.svg" alt="" width="68">

# QueueGuard v2

[![CI](https://github.com/alijbareen/queueguard/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/alijbareen/queueguard/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/alijbareen/queueguard.svg)](https://pkg.go.dev/github.com/alijbareen/queueguard)

A PostgreSQL background job library and CLI for Go. Trace a job from its first claim through every retry, see when a worker disappeared, and replay the exact revision you inspected.

**Why revision matters.** An operator investigates job 42 at revision 4. A teammate replays it and the job fails again. The state is dead again, but the history has changed. A second replay using revision 4 is rejected. Inspect again before deciding whether to retry.

**Upgrading from v0.1?** Read the [cutover and rollback guide](docs/upgrade-v2.md) first. The new schema requires downtime. Existing jobs move to the default queue.

## Try a failure locally

Use an isolated development database. The demo consumes any eligible job in its schema. With Go 1.25+, Docker Compose and OpenSSL installed, run in one shell from a fresh clone.

```sh
git clone https://github.com/alijbareen/queueguard.git
cd queueguard
git switch feature/queueguard-v2
export PGPASSWORD="$(openssl rand -hex 16)"
docker compose up -d --wait
export DATABASE_URL='postgres://postgres@127.0.0.1:5449/queueguard?sslmode=disable'
go build -o ./queueguard ./cmd/queueguard
./queueguard migrate
DEMO_FAIL=1 go run ./examples/demo
./queueguard dead-letter summary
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

## Install from source

Build the CLI from this checkout. To try the library from another Go module before tagging, use the v2 source directory as a local replacement.

```sh
go install ./cmd/queueguard
# In the consuming module, with QUEUEGUARD_DIR set to the absolute checkout path
go mod edit -replace github.com/alijbareen/queueguard/v2="$QUEUEGUARD_DIR"
go get github.com/alijbareen/queueguard/v2
```

Supply DATABASE_URL through the environment. Use verified TLS for remote databases. QueueGuard registers the postgres driver from lib/pq. Apply migrations once per schema with `queueguard migrate` before starting workers.

```go
// db is an open *sql.DB. Import github.com/alijbareen/queueguard/v2.
q := queueguard.Queue{DB: db, Name: "billing"}
id, err := q.Enqueue(ctx, "invoice", invoiceID, queueguard.Options{
    Key: fmt.Sprintf("invoice:%d", invoiceID), MaxAttempts: 4,
})
if err != nil { return err }
slog.Info("queued", "id", id)
```

For an atomic business write and enqueue, call `q.EnqueueTx(ctx, tx, kind, value, opts)` in the same transaction. Roll back on either error. Workers only see committed rows.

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

Here sendInvoice is application code that passes the last argument as a downstream idempotency key. See the [runnable demo](examples/demo/main.go). Mount `http.HandlerFunc(q.Metrics)` privately for Prometheus gauges such as `queueguard_jobs{queue="billing",state="dead"}`.

## Operations

Flags precede the command. The default queue is named `default`. List and history accept limits of 1–500. Continue with the last ID for jobs or last revision for history. Pages use exclusive cursors and reflect current state.

```sh
queueguard --queue billing dead-letter summary
queueguard --queue billing --limit 20 jobs list dead
queueguard --queue billing --before 42 --limit 20 jobs list dead
queueguard --queue billing --before 7 jobs history 42
```

The summary reports the count, latest failure time and an example ID for each kind and terminal event. Inspect the example for details. Replayed jobs leave the summary immediately.


| Command after queueguard | Behavior |
|---|---|
| migrate / stats | Apply embedded schema / count nonempty states |
| jobs list [STATE] | Newest 100 jobs by default, payload omitted |
| jobs history ID | Page through events, newest first |
| jobs inspect ID | Consistent JSON snapshot and event history |
| jobs retry ID REVISION | Make a pending retry due now, keeping the budget |
| jobs cancel ID REVISION | Fence a queued or running job |
| dead-letter list | Newest 100 dead jobs by default |
| dead-letter summary | Group current failures by kind and event |
| dead-letter replay ID REVISION | Reset a dead job's budget and retain its ID and history |

A nonzero exit means the command failed or its outcome is uncertain. Inspect before repeating a mutation. Error text and panic values are persisted up to 2 KiB. Keep sensitive data out of errors and worker labels.

## Architecture

```mermaid
flowchart LR
  App -->|enqueue in SQL transaction| PG[(PostgreSQL)]
  Workers -->|claim and commit| PG
  Workers -->|outside transaction| Handler
  Handler -->|result| Workers
  Workers -->|lease renewal| PG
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

Workers recover one expired lease before looking for ready work. SELECT FOR UPDATE SKIP LOCKED lets other workers skip contended rows. [Heartbeats](docs/adr/003-renewal.md) change only the lease. Each state transition increments revision and inserts one event under the same lock. The claim transaction ends before handler execution. [Original fixed leases](docs/adr/001-claims.md) · [Replay design](docs/adr/002-history.md)

## Delivery contract

- At-least-once processing with a finite claim budget. A crash after a side effect and before acknowledgment can duplicate the effect. Repeated crashes before handler entry can exhaust all claims. Recovery requires active workers and an available database.
- A nonempty key deduplicates per queue and kind for the lifetime of the row, including completed jobs. First payload wins. Use a unique business constraint or idempotent downstream API for effects.
- The worker renews at one third of the lease duration, using PostgreSQL time. Cancellation immediately fences the result. A handler sees cancellation on the next renewal attempt. A renewal error cancels the handler and leaves the claim for recovery. External effects cannot be undone. Run cancellation stops polling and drains claimed work. Handlers must honor deadlines.
- Queue.Name selects a work stream, with an empty name mapping to default. Every worker must handle all kinds in its queue. Use separate databases or schemas with restricted roles for access isolation. Priority can starve lower-ranked jobs. No FIFO guarantee under contention. No automatic pruning. History and metrics scans grow with retained rows.

## Configuration

| Field | Default | Meaning |
|---|---|---|
| Config.Concurrency | 1 | Goroutines per Run |
| Poll | 250 ms | Delay after empty polls or database errors |
| Lease | 15 s | Renewable ownership, 300 ms to 1 h. Allow pool headroom for heartbeats |
| Timeout | 1 min | Cooperative handler deadline, 1 ms to 24 h |
| Backoff / MaxBackoff | 1 s / 1 h | Double per failure to cap, sample uniformly from upper half. Minimum base 1 ms, maximum cap 30 days |
| Worker / Logger | empty / slog.Default() | Event attribution and process logs |
| Options.At / Priority | now / 0 | Earliest start and rank, higher first |
| MaxAttempts / Key | 5 / empty | Total claims per cycle and optional deduplication key |

## Choosing a queue

[River](https://riverqueue.com/docs) offers transactional enqueueing, unique jobs and a web UI. [Asynq](https://github.com/hibiken/asynq) and [gocraft/work](https://github.com/gocraft/work) use Redis. QueueGuard targets teams that already run PostgreSQL and want a small SQL-backed history and revision-checked CLI. Evaluate mature alternatives if you need a dashboard or workflow orchestration.

## Measurements

Serial autocommit inserts of the JSON string "hello" into a fresh schema, PostgreSQL 14.23 over a Unix socket, Apple M3 Pro, darwin/arm64, Go 1.26.12. Three local BenchmarkEnqueue runs measured **102,317 / 103,989 / 105,378 ns/op** at 42 / 41 / 41 allocations per operation. The earlier v0.1 runs measured 75,714–79,860 ns/op on this machine. The runs were separate and do not isolate the cost of individual changes. These measure enqueue latency only. Storage, network and durability settings matter. Set TEST_DATABASE_URL to a disposable database and run `make bench`.

## Roadmap

Investigate retention with explicit key expiry and measure queue latency under mixed workloads. [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT](LICENSE)
