# 003 · Renew ownership independently of the handler timeout

A fixed lease coupled recovery time to maximum handler duration. A job with a one-hour timeout could stall for an hour after a worker crash. V2 defaults to a 15-second lease with renewal every five seconds.

The renewal transaction locks the row by queue, ID, revision and running state, then checks expiry against the database clock. It changes only the lease. A heartbeat preserves the revision used by operators and avoids filling history with routine events. A canceled job cannot be renewed. Workers cancel their handler context if renewal fails and leave recovery to the database lease protocol. Handler shutdown joins the heartbeat before attempting acknowledgment.

There is a cost. Long-running jobs produce extra writes and need timely access to the pool. An unavailable database can cause duplicate work. External effects still require application idempotency. A handler that ignores cancellation can outlive its lease.
