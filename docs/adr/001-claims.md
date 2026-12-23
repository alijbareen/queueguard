# 001 · Short claims and fixed leases

Accepted for 0.1. A handler can wait on an external service. Holding an open transaction for that wait consumes a connection and makes uncommitted ownership difficult to inspect.

Lock one due row using SKIP LOCKED. Increment the attempt and revision, set a database-time deadline, append the claim and commit. Execute outside the transaction. Acknowledge under a fresh lock after checking revision, state and expiry. Every mutation increases revision, even when replay resets attempt to zero.

A fixed deadline keeps the protocol small. A suspended process can resume after another worker takes over. Fencing protects the database result only. External calls need stable idempotency keys. Revisit renewable leases if jobs need unpredictable runtimes.
