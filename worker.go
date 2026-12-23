package queueguard

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Config sets worker limits. Zero values select defaults documented in README.
type Config struct {
	// Lease bounds crash detection time. Workers renew every third of this duration.
	Lease                              time.Duration
	Concurrency                        int
	Poll, Timeout, Backoff, MaxBackoff time.Duration
	Worker                             string
	Logger                             *slog.Logger
}

func (c *Config) defaults() error {
	if c.Lease == 0 {
		c.Lease = 15 * time.Second
	}
	if c.Lease < 300*time.Millisecond || c.Lease > time.Hour {
		return errors.New("lease must be between 300ms and 1h")
	}
	if c.Concurrency == 0 {
		c.Concurrency = 1
	}
	if c.Poll == 0 {
		c.Poll = 250 * time.Millisecond
	}
	if c.Timeout == 0 {
		c.Timeout = time.Minute
	}
	if c.Backoff == 0 {
		c.Backoff = time.Second
	}
	if c.MaxBackoff == 0 {
		c.MaxBackoff = time.Hour
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.Concurrency < 1 || c.Timeout < time.Millisecond || c.Timeout > 24*time.Hour || c.Poll <= 0 || c.Backoff < time.Millisecond || c.MaxBackoff < c.Backoff || c.MaxBackoff > 30*24*time.Hour {
		return errors.New("invalid worker limits")
	}
	return nil
}

func (c Config) delay(n int) time.Duration {
	d := c.Backoff
	for n > 1 && d < c.MaxBackoff {
		d = min(d*2, c.MaxBackoff)
		n--
	}
	return d/2 + rand.N(d/2)
}

// ErrConflict means an action's state, lease or revision precondition failed.
var ErrConflict = errors.New("job changed or action invalid; inspect again")

// All transitions lock a single row and append the corresponding event before commit.
func save(ctx context.Context, tx *sql.Tx, j *Job, event, detail, worker string, delay time.Duration) error {
	detail = strings.ToValidUTF8(strings.ReplaceAll(detail, "\x00", ""), "?")
	if len(detail) > 2048 {
		detail = strings.ToValidUTF8(detail[:2048], "")
	}
	var next any
	if j.State == "queued" {
		next = delay.Microseconds()
	}
	var lease any
	if j.State == "running" {
		lease = delay.Microseconds()
	}
	e := tx.QueryRowContext(ctx, `UPDATE queueguard_tasks SET state=$2,attempt=$3,revision=revision+1,
 due=COALESCE(clock_timestamp()+$4::bigint*interval '1 microsecond',due),
 lease=clock_timestamp()+$5::bigint*interval '1 microsecond'
 WHERE id=$1 RETURNING revision,due,lease`, j.ID, j.State, j.Attempt, next, lease).Scan(&j.Revision, &j.Due, &j.Lease)
	if e != nil {
		return e
	}
	if next != nil {
		next = j.Due
	}
	_, e = tx.ExecContext(ctx, `INSERT INTO queueguard_events(job,revision,attempt,event,detail,worker,next_due) VALUES($1,$2,$3,$4,$5,$6,$7)`, j.ID, j.Revision, j.Attempt, event, detail, worker, next)
	if e != nil {
		return e
	}
	return tx.Commit()
}

// Action applies retry (queued), replay (dead) or cancel (queued/running).
// Replay resets the attempt budget but retains the original ID and full history.
func (q Queue) Action(ctx context.Context, id, revision int64, action string) error {
	tx, e := q.DB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	j, e := read(tx.QueryRowContext(ctx, "SELECT "+fields+" FROM queueguard_tasks WHERE id=$1 AND queue=$2 FOR UPDATE", id, q.name()))
	if e != nil {
		return e
	}
	if j.Revision != revision {
		return ErrConflict
	}
	switch {
	case action == "replay" && j.State == "dead":
		j.State = "queued"
		j.Attempt = 0
	case action == "retry" && j.State == "queued" && j.Attempt > 0:
	case action == "cancel" && (j.State == "queued" || j.State == "running"):
		j.State = "canceled"
	default:
		return ErrConflict
	}
	return save(ctx, tx, &j, action, "", "operator", 0)
}

func (c Config) fail(ctx context.Context, tx *sql.Tx, j Job, event, detail string) error {
	j.State = "queued"
	if j.Attempt >= j.Maximum {
		j.State = "dead"
		event += "_dead"
	}
	return save(ctx, tx, &j, event, detail, c.Worker, c.delay(j.Attempt))
}

func (q Queue) claim(ctx context.Context, c Config) (Job, error) {
	tx, e := q.DB.BeginTx(ctx, nil)
	if e != nil {
		return Job{}, e
	}
	defer func() { _ = tx.Rollback() }()
	j, e := read(tx.QueryRowContext(ctx, "SELECT "+fields+` FROM queueguard_tasks WHERE queue=$1 AND state='running' AND lease<=now() ORDER BY lease LIMIT 1 FOR UPDATE SKIP LOCKED`, q.name()))
	if e == nil {
		return Job{}, c.fail(ctx, tx, j, "expired", "lease elapsed without acknowledgment")
	}
	if !errors.Is(e, sql.ErrNoRows) {
		return Job{}, e
	}
	j, e = read(tx.QueryRowContext(ctx, "SELECT "+fields+` FROM queueguard_tasks WHERE queue=$1 AND state='queued' AND due<=now() ORDER BY priority DESC,due,id LIMIT 1 FOR UPDATE SKIP LOCKED`, q.name()))
	if e != nil {
		return Job{}, e
	}
	j.Attempt++
	j.State = "running"
	e = save(ctx, tx, &j, "claimed", "", c.Worker, c.Lease)
	return j, e
}

func (q Queue) finish(ctx context.Context, c Config, j Job, event, detail string) error {
	tx, e := q.DB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	// Check wall time only after any conflicting row lock has been released.
	var locked int64
	e = tx.QueryRowContext(ctx, "SELECT revision FROM queueguard_tasks WHERE id=$1 AND queue=$2 FOR UPDATE", j.ID, q.name()).Scan(&locked)
	if e != nil {
		return e
	}
	if locked != j.Revision {
		return ErrConflict
	}
	var valid bool
	e = tx.QueryRowContext(ctx, `SELECT state='running' AND lease>clock_timestamp() FROM queueguard_tasks WHERE id=$1`, j.ID).Scan(&valid)
	if e != nil {
		return e
	}
	if !valid {
		return ErrConflict
	}
	if event != "done" {
		return c.fail(ctx, tx, j, event, detail)
	}
	j.State = "done"
	return save(ctx, tx, &j, event, "", c.Worker, 0)
}

// Handler must honor cancellation and tolerate duplicate delivery.
type Handler func(context.Context, Job) error

func invoke(ctx context.Context, h Handler, j Job) (event, detail string) {
	defer func() {
		if v := recover(); v != nil {
			event = "panic"
			detail = fmt.Sprint(v)
		}
	}()
	err := h(ctx, j)
	if ctx.Err() != nil {
		return "timeout", ctx.Err().Error()
	}
	if err != nil {
		return "failed", err.Error()
	}
	return "done", ""
}

// Run polls until ctx is canceled, then drains active handlers within their own
// cooperative timeouts. Database failures are logged and retried.
func (q Queue) Run(ctx context.Context, c Config, h Handler) error {
	if h == nil {
		return errors.New("handler required")
	}
	if e := c.defaults(); e != nil {
		return e
	}
	var wg sync.WaitGroup
	for range c.Concurrency {
		wg.Go(func() {
			for ctx.Err() == nil {
				j, e := q.claim(ctx, c)
				if e == nil && j.ID != 0 {
					var event string
					event, e = q.handle(context.WithoutCancel(ctx), c, j, h)
					if e == nil {
						c.Logger.Info("job settled", "queue", q.name(), "worker", c.Worker, "id", j.ID, "attempt", j.Attempt, "event", event)
						continue
					}
				}
				if e == nil {
					continue
				}
				if !errors.Is(e, sql.ErrNoRows) && (ctx.Err() == nil || j.ID != 0) {
					c.Logger.Warn("queue operation failed", "queue", q.name(), "worker", c.Worker, "id", j.ID, "error_type", fmt.Sprintf("%T", e), "conflict", errors.Is(e, ErrConflict))
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(c.Poll):
				}
			}
		})
	}
	wg.Wait()
	return nil
}

// Metrics serves live Prometheus state gauges. Mount on a private endpoint.
func (q Queue) Metrics(w http.ResponseWriter, r *http.Request) {
	counts, e := q.Stats(r.Context())
	if e != nil {
		http.Error(w, "queue unavailable", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	_, _ = fmt.Fprintln(w, "# HELP queueguard_jobs Current jobs by queue and state.")
	_, _ = fmt.Fprintln(w, "# TYPE queueguard_jobs gauge")
	label := strings.NewReplacer("\\", "\\\\", "\n", "\\n", "\"", "\\\"").Replace(q.name())
	for _, s := range []string{"queued", "running", "dead", "done", "canceled"} {
		_, _ = fmt.Fprintf(w, "queueguard_jobs{queue=\"%s\",state=%q} %d\n", label, s, counts[s])
	}
}
