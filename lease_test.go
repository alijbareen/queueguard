package queueguard

import (
	"context"
	"testing"
	"time"
)

func TestRenewAndCancel(t *testing.T) {
	q := database(t)
	ctx, stop := context.WithTimeout(t.Context(), 6*time.Second)
	defer stop()
	id, e := q.Enqueue(ctx, "long", nil, Options{})
	check(t, e)
	c := Config{Lease: 900 * time.Millisecond, Timeout: 4 * time.Second, Poll: time.Millisecond}
	started := make(chan Job, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- q.Run(ctx, c, func(run context.Context, j Job) error {
			started <- j
			<-run.Done()
			stop()
			return run.Err()
		})
	}()
	var j Job
	select {
	case j = <-started:
	case <-ctx.Done():
		t.Fatal("worker never started")
	}
	time.Sleep(1100 * time.Millisecond)
	jobs, e := q.List(ctx, "running")
	check(t, e)
	if len(jobs) != 1 || !jobs[0].Lease.After(*j.Lease) || jobs[0].Revision != j.Revision {
		t.Fatal("renewal did not preserve ownership")
	}
	check(t, q.Action(ctx, id, j.Revision, "cancel"))
	select {
	case e = <-finished:
		check(t, e)
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not observe cancellation")
	}
	if q.renew(t.Context(), j, c.Lease) != ErrConflict {
		t.Fatal("canceled job renewed")
	}
	jobs, e = q.List(t.Context(), "canceled")
	check(t, e)
	if len(jobs) != 1 || jobs[0].Revision != 2 {
		t.Fatal(jobs)
	}
}

func TestExpiredLeaseCannotRenew(t *testing.T) {
	q := database(t)
	ctx := t.Context()
	_, e := q.Enqueue(ctx, "test", nil, Options{})
	check(t, e)
	c := Config{}
	check(t, c.defaults())
	j, e := q.claim(ctx, c)
	check(t, e)
	_, e = q.DB.ExecContext(ctx, "UPDATE queueguard_tasks SET lease=now()")
	check(t, e)
	if q.renew(ctx, j, c.Lease) != ErrConflict {
		t.Fatal("revived expired lease")
	}
	if q.finish(ctx, c, j, "done", "") != ErrConflict {
		t.Fatal("acknowledged expired lease")
	}
	if e = q.Run(ctx, Config{Lease: time.Millisecond}, func(context.Context, Job) error { return nil }); e == nil {
		t.Fatal("accepted tiny lease")
	}
}
