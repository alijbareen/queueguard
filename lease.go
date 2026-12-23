package queueguard

import (
	"context"
	"database/sql"
	"errors"
	"time"
)

// renew extends only the current, live claim. Take the lock first so a wait
// on another transaction cannot revive a lease that expired during the wait.
func (q Queue) renew(ctx context.Context, j Job, lease time.Duration) error {
	tx, e := q.DB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	var id int64
	e = tx.QueryRowContext(ctx, `SELECT id FROM queueguard_tasks
 WHERE queue=$1 AND id=$2 AND revision=$3 AND state='running' FOR UPDATE`,
		q.name(), j.ID, j.Revision).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		return ErrConflict
	}
	if e != nil {
		return e
	}
	e = tx.QueryRowContext(ctx, `UPDATE queueguard_tasks
 SET lease=clock_timestamp()+$2::bigint*interval '1 microsecond'
 WHERE id=$1 AND lease>clock_timestamp() RETURNING id`, id, lease.Microseconds()).Scan(&id)
	if errors.Is(e, sql.ErrNoRows) {
		return ErrConflict
	}
	if e != nil {
		return e
	}
	return tx.Commit()
}

// Keep renewal independent of shutdown while draining. Stop and join the
// heartbeat before acknowledging so it cannot race with the final update.
func (q Queue) handle(base context.Context, c Config, j Job, h Handler) (string, error) {
	run, cancel := context.WithTimeout(base, c.Timeout)
	defer cancel()
	done := make(chan struct{})
	stopped := make(chan error, 1)
	go func() {
		interval := c.Lease / 3
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				stopped <- nil
				return
			case <-run.Done():
				stopped <- nil
				return
			case <-ticker.C:
				beat, stop := context.WithTimeout(base, interval)
				err := q.renew(beat, j, c.Lease)
				stop()
				if err != nil {
					cancel()
					stopped <- err
					return
				}
			}
		}
	}()
	event, detail := invoke(run, h, j)
	close(done)
	if err := <-stopped; err != nil {
		return "ownership_lost", err
	}
	ack, stop := context.WithTimeout(base, min(10*time.Second, c.Lease/3))
	defer stop()
	return event, q.finish(ack, c, j, event, detail)
}
