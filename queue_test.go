package queueguard

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func check(t testing.TB, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

func database(t testing.TB) Queue {
	t.Helper()
	q, _ := isolatedDatabase(t)
	return q
}

func isolatedDatabase(t testing.TB) (Queue, string) {
	t.Helper()
	d := os.Getenv("TEST_DATABASE_URL")
	if d == "" {
		t.Skip("set TEST_DATABASE_URL")
	}
	admin, e := sql.Open("postgres", d)
	check(t, e)
	t.Cleanup(func() { check(t, admin.Close()) })
	schema := fmt.Sprintf("test_%d", time.Now().UnixNano())
	_, e = admin.Exec("CREATE SCHEMA " + schema)
	check(t, e)
	t.Cleanup(func() { _, e := admin.Exec("DROP SCHEMA " + schema + " CASCADE"); check(t, e) })
	if strings.HasPrefix(d, "postgres://") || strings.HasPrefix(d, "postgresql://") {
		sep := "?"
		if strings.Contains(d, "?") {
			sep = "&"
		}
		d += sep + "search_path=" + schema
	} else {
		d += " search_path=" + schema
	}
	db, e := sql.Open("postgres", d)
	check(t, e)
	t.Cleanup(func() { check(t, db.Close()) })
	q := Queue{DB: db}
	check(t, q.Migrate(t.Context()))
	check(t, q.Migrate(t.Context()))
	return q, d
}

func TestLimits(t *testing.T) {
	c := Config{}
	check(t, c.defaults())
	for n := 1; n <= 50; n++ {
		d := c.delay(n)
		cap := min(time.Second<<min(n-1, 15), time.Hour)
		if d < cap/2 || d >= cap {
			t.Fatal(d)
		}
	}
	c.Poll = -1
	if c.defaults() == nil {
		t.Fatal("negative poll")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for want, h := range map[string]Handler{
		"panic":   func(context.Context, Job) error { panic("oops") },
		"timeout": func(context.Context, Job) error { return nil },
	} {
		if got, _ := invoke(ctx, h, Job{}); got != want {
			t.Fatal(got)
		}
	}
}

func TestOrderingAndRollback(t *testing.T) {
	q := database(t)
	ctx := t.Context()
	tx, e := q.DB.Begin()
	check(t, e)
	_, e = q.EnqueueTx(ctx, tx, "rolled", nil, Options{Priority: 50})
	check(t, e)
	check(t, tx.Rollback())
	_, e = q.Enqueue(ctx, "future", nil, Options{Priority: 30, At: time.Now().Add(time.Hour)})
	check(t, e)
	_, e = q.Enqueue(ctx, "low", nil, Options{})
	check(t, e)
	tx, e = q.DB.Begin()
	check(t, e)
	id, e := q.EnqueueTx(ctx, tx, "now", nil, Options{Priority: 5})
	check(t, e)
	check(t, tx.Commit())
	c := Config{}
	check(t, c.defaults())
	j, e := q.claim(ctx, c)
	check(t, e)
	if j.ID != id {
		t.Fatal(j)
	}
	check(t, q.Action(ctx, id, j.Revision, "cancel"))
	if q.finish(ctx, c, j, "done", "") != ErrConflict {
		t.Fatal("late ack")
	}
	j, e = q.claim(ctx, c)
	check(t, e)
	if j.Kind != "low" {
		t.Fatal(j)
	}
	if _, e = q.claim(ctx, c); e != sql.ErrNoRows {
		t.Fatal(e)
	}
}

func TestCrashReplay(t *testing.T) {
	q := database(t)
	ctx := t.Context()
	c := Config{Worker: "one"}
	check(t, c.defaults())
	id, e := q.Enqueue(ctx, "test", "private", Options{MaxAttempts: 2})
	check(t, e)
	old, e := q.claim(ctx, c)
	check(t, e)
	// Abandon the committed claim and advance its lease without sleeping.
	_, e = q.DB.Exec("UPDATE queueguard_tasks SET lease=now()")
	check(t, e)
	_, e = q.claim(ctx, c)
	check(t, e)
	check(t, q.Action(ctx, id, 2, "retry"))
	j, e := q.claim(ctx, c)
	check(t, e)
	if q.finish(ctx, c, old, "done", "") != ErrConflict {
		t.Fatal("stale ack")
	}
	check(t, q.finish(ctx, c, j, "failed", "bad\x00input"))
	jobs, e := q.List(ctx, "dead")
	check(t, e)
	if len(jobs) != 1 {
		t.Fatal(jobs)
	}
	var wg sync.WaitGroup
	var wins atomic.Int32
	for range 8 {
		wg.Go(func() {
			e := q.Action(ctx, id, jobs[0].Revision, "replay")
			if e == nil {
				wins.Add(1)
			} else if e != ErrConflict {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatal(wins.Load())
	}
	b, e := q.Inspect(ctx, id)
	check(t, e)
	for _, s := range []string{"expired", "retry", "badinput", "failed_dead", "replay"} {
		if !strings.Contains(string(b), s) {
			t.Fatal(string(b))
		}
	}
	if strings.Contains(string(b), "private") {
		t.Fatal("payload leaked")
	}
	j, e = q.claim(ctx, c)
	check(t, e)
	if j.Attempt != 1 {
		t.Fatal(j)
	}
	check(t, q.finish(ctx, c, j, "done", ""))
	w := httptest.NewRecorder()
	q.Metrics(w, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(w.Body.String(), `{queue="default",state="done"} 1`) {
		t.Fatal(w.Body)
	}
}

func TestWorkers(t *testing.T) {
	q := database(t)
	ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
	defer stop()
	var wg sync.WaitGroup
	for range 12 {
		wg.Go(func() {
			_, e := q.Enqueue(ctx, "same", nil, Options{Key: "one"})
			if e != nil {
				t.Error(e)
			}
		})
	}
	wg.Wait()
	for range 19 {
		_, e := q.Enqueue(ctx, "more", nil, Options{})
		check(t, e)
	}
	var seen sync.Map
	var count atomic.Int32
	check(t, q.Run(ctx, Config{Concurrency: 6, Poll: time.Millisecond, Backoff: time.Millisecond}, func(run context.Context, j Job) error {
		if j.Attempt == 1 {
			return errors.New("transient")
		}
		if _, loaded := seen.LoadOrStore(j.ID, true); loaded {
			t.Error("duplicate")
		}
		if count.Add(1) == 20 {
			stop()
			time.Sleep(5 * time.Millisecond)
			if run.Err() != nil {
				t.Error("drain interrupted")
			}
		}
		return nil
	}))
	m, e := q.Stats(t.Context())
	check(t, e)
	if m["done"] != 20 || len(m) != 1 {
		t.Fatal(m)
	}
}

func BenchmarkEnqueue(b *testing.B) {
	q := database(b)
	for b.Loop() {
		_, e := q.Enqueue(b.Context(), "demo", "hello", Options{})
		check(b, e)
	}
}

func TestTimeoutAndPanic(t *testing.T) {
	q := database(t)
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	id, e := q.Enqueue(ctx, "slow", nil, Options{MaxAttempts: 2})
	check(t, e)
	check(t, q.Run(ctx, Config{Poll: time.Millisecond, Timeout: 10 * time.Millisecond, Backoff: time.Millisecond}, func(run context.Context, j Job) error {
		if j.Attempt == 1 {
			<-run.Done()
			return run.Err()
		}
		stop()
		panic("bad input")
	}))
	b, e := q.Inspect(t.Context(), id)
	check(t, e)
	if !strings.Contains(string(b), "timeout") || !strings.Contains(string(b), "panic_dead") {
		t.Fatal(string(b))
	}
}

func TestSkipLocked(t *testing.T) {
	q := database(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, e := q.Enqueue(ctx, "first", nil, Options{})
	check(t, e)
	_, e = q.Enqueue(ctx, "second", nil, Options{})
	check(t, e)
	tx, e := q.DB.BeginTx(ctx, nil)
	check(t, e)
	defer func() { _ = tx.Rollback() }()
	_, e = tx.Exec("SELECT id FROM queueguard_tasks ORDER BY id LIMIT 1 FOR UPDATE")
	check(t, e)
	c := Config{}
	check(t, c.defaults())
	j, e := q.claim(ctx, c)
	check(t, e)
	if j.Kind != "second" {
		t.Fatal(j)
	}
}

func TestProcessCrash(t *testing.T) {
	const exitDuringHandler = 73
	if dsn := os.Getenv("QUEUEGUARD_CRASH_TEST_DSN"); dsn != "" {
		db, e := sql.Open("postgres", dsn)
		check(t, e)
		check(t, (Queue{DB: db}).Run(t.Context(), Config{Worker: "crashing"}, func(context.Context, Job) error {
			os.Exit(exitDuringHandler)
			return nil
		}))
		t.Fatal("child returned without crashing")
	}
	q, dsn := isolatedDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	id, e := q.Enqueue(ctx, "demo", nil, Options{MaxAttempts: 2})
	check(t, e)
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestProcessCrash$")
	child.Env = append(os.Environ(), "QUEUEGUARD_CRASH_TEST_DSN="+dsn)
	var exit *exec.ExitError
	if err := child.Run(); !errors.As(err, &exit) || exit.ExitCode() != exitDuringHandler {
		t.Fatalf("unexpected child exit: %v", err)
	}
	jobs, e := q.List(ctx, "running")
	check(t, e)
	if len(jobs) != 1 || jobs[0].ID != id || jobs[0].Attempt != 1 {
		t.Fatalf("missing committed claim: %v", jobs)
	}
	// Advance the expired deadline instead of waiting for the full lease.
	_, e = q.DB.ExecContext(ctx, "UPDATE queueguard_tasks SET lease=now() WHERE id=$1", id)
	check(t, e)
	check(t, q.Run(ctx, Config{Worker: "replacement", Poll: time.Millisecond, Backoff: time.Millisecond}, func(_ context.Context, j Job) error {
		if j.ID != id || j.Attempt != 2 {
			t.Errorf("unexpected redelivery: %v", j)
		}
		cancel()
		return nil
	}))
	jobs, e = q.List(t.Context(), "done")
	check(t, e)
	if len(jobs) != 1 || jobs[0].Revision != 4 {
		t.Fatalf("expected claim, expiry, reclaim and completion: %v", jobs)
	}
}
