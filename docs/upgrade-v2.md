# Upgrade from v0.1.0 to v2

Plan a maintenance window. Migration 002 takes an exclusive lock, rebuilds indexes, and changes the table name. It is transactional. A successful migration is incompatible with the old CLI, producers and workers. Do not run mixed versions or use a rolling deployment.

## Rehearse first

1. Restore a backup into an isolated database. Confirm your restore procedure and measure migration duration with realistic row counts. Reserve space for rebuilt indexes.
2. Record counts by state with the old CLI. Inspect representative dead jobs and confirm no running jobs remain after draining the workers.
3. Run the new CLI against the copy with a migration role. Use the same schema search path as before. The CLI has a 15-second deadline. For a larger database use Queue.Migrate with an explicit longer context deadline. After any connection failure check queueguard_versions before retrying.
4. Compare counts with the new CLI and inspect the same job IDs. Prior rows belong to default. IDs, keys, budgets, scheduled times, revisions and history are preserved. A previously abandoned job still has its original expiry.
5. Verify permissions on queueguard_tasks, queueguard_events and the existing ID sequence. Test producers, workers and monitoring on the copy.

## Cutover

Pause producers and scheduled processes. Drain workers and confirm all old clients are stopped. Take a recoverable backup. Run the rehearsed migration and checks. Restart v2 workers before enabling producers. Keep existing producers on default until the old backlog drains. Changing queue names creates a new deduplication scope.

If migration rolls back, verify schema version 1 before restarting v0.1. After commit, stop all clients and restore the pre-upgrade backup to roll back. Reconcile writes and external effects since the backup first. There is no automatic downgrade.

## Source changes

- Import github.com/alijbareen/queueguard/v2. Use keyed struct literals such as queueguard.Queue{DB: db, Name: "mail"}.
- Replace package-level queueguard.EnqueueTx with q.EnqueueTx on the same queue handle used for processing.
- Keep the handler timeout separate from the lease. Budget connections for renewals and acknowledgments even when handlers use the pool. On renewal failure the handler context is canceled and the claim recovers through expiry.
- CLI list results add Queue. Metrics add the queue label. Update dashboards and scrape each queue handler separately.
- Database roles still control access. Queue names route work within a trusted schema. They provide no security boundary.
