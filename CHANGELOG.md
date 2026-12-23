# Changelog

## v2.0.0 (unreleased)

- Route work by queue with independent deduplication, scoped diagnostics and queue-labeled metrics.
- Renew leases independently of job timeouts. Signal cooperative cancellation on ownership loss.
- Page through jobs and events and group dead letters by kind and terminal event.
- Breaking changes include the /v2 module path, Queue.EnqueueTx method and schema migration 002. Follow the [upgrade guide](docs/upgrade-v2.md) before installing.

## v0.1.0

Initial Go library and operator CLI. Includes scheduled and transactional enqueueing, concurrent workers, bounded retries, lease recovery, revision-checked replay, JSON diagnostics and Prometheus state gauges.
