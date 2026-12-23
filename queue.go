// Package queueguard runs leased PostgreSQL jobs and preserves a revisioned event log.
package queueguard

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	_ "github.com/lib/pq"
	"time"
)

//go:embed migrations/001.sql
var initial string

// Queue shares the caller's database pool. Its zero value is invalid.
type Queue struct{ DB *sql.DB }

// Migrate applies the embedded schema once under a transaction lock.
func (q Queue) Migrate(ctx context.Context) error {
	tx, e := q.DB.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }()
	if _, e = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(78634343);
 CREATE TABLE IF NOT EXISTS queueguard_versions(version integer PRIMARY KEY)`); e != nil {
		return e
	}
	var applied bool
	if e = tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT FROM queueguard_versions WHERE version=1)").Scan(&applied); e != nil {
		return e
	}
	if !applied {
		if _, e = tx.ExecContext(ctx, initial+"INSERT INTO queueguard_versions VALUES(1)"); e != nil {
			return e
		}
	}
	return tx.Commit()
}

// Options controls scheduling. A nonempty Key is unique per kind across all states.
type Options struct {
	Key         string
	Priority    int
	At          time.Time
	MaxAttempts int
}

// Enqueue inserts a JSON job or returns the original ID for an existing key.
func (q Queue) Enqueue(ctx context.Context, kind string, value any, o Options) (int64, error) {
	return insert(ctx, q.DB, kind, value, o)
}

// EnqueueTx uses the caller's transaction. The caller must commit it.
func EnqueueTx(ctx context.Context, tx *sql.Tx, kind string, value any, o Options) (int64, error) {
	return insert(ctx, tx, kind, value, o)
}

func insert(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, kind string, value any, o Options) (int64, error) {
	if kind == "" || o.MaxAttempts < 0 {
		return 0, errors.New("invalid kind or attempt limit")
	}
	if o.MaxAttempts == 0 {
		o.MaxAttempts = 5
	}
	var at any
	if !o.At.IsZero() {
		at = o.At
	}
	b, e := json.Marshal(value)
	if e != nil {
		return 0, e
	}
	var id int64
	e = db.QueryRowContext(ctx, `INSERT INTO queueguard_jobs(kind,payload,dedup,priority,due,maximum)
 VALUES($1,$2,NULLIF($3,''),$4,COALESCE($5::timestamptz,now()),$6)
 ON CONFLICT(kind,dedup) DO UPDATE SET kind=excluded.kind RETURNING id`, kind, string(b), o.Key, o.Priority, at, o.MaxAttempts).Scan(&id)
	return id, e
}

// Job is a snapshot. Revision fences stale owners and operator actions.
type Job struct {
	ID, Revision               int64
	Kind, State                string
	Payload                    json.RawMessage
	Attempt, Maximum, Priority int
	Due                        time.Time
	Lease                      *time.Time
}

const fields = "id,revision,kind,state,payload::text,attempt,maximum,priority,due,lease"

func read(row interface{ Scan(...any) error }) (j Job, e error) {
	var b string
	e = row.Scan(&j.ID, &j.Revision, &j.Kind, &j.State, &b, &j.Attempt, &j.Maximum, &j.Priority, &j.Due, &j.Lease)
	j.Payload = json.RawMessage(b)
	return
}

// Inspect returns a single consistent JSON snapshot, excluding payload and dedup key.
func (q Queue) Inspect(ctx context.Context, id int64) (json.RawMessage, error) {
	var b []byte
	e := q.DB.QueryRowContext(ctx, `SELECT (to_jsonb(j)-'payload'-'dedup') ||
 jsonb_build_object('history',COALESCE((SELECT jsonb_agg(to_jsonb(e) ORDER BY revision)
 FROM queueguard_events e WHERE job=j.id),'[]')) FROM queueguard_jobs j WHERE id=$1`, id).Scan(&b)
	return b, e
}

// Stats returns counts by state, omitting empty states.
func (q Queue) Stats(ctx context.Context) (map[string]int64, error) {
	rows, e := q.DB.QueryContext(ctx, "SELECT state,count(*) FROM queueguard_jobs GROUP BY state")
	if e != nil {
		return nil, e
	}
	defer func() { _ = rows.Close() }()
	m := map[string]int64{}
	for rows.Next() {
		var s string
		var n int64
		if e = rows.Scan(&s, &n); e != nil {
			return nil, e
		}
		m[s] = n
	}
	return m, rows.Err()
}

// List returns at most 100 newest jobs with payloads omitted. Empty state matches all.
func (q Queue) List(ctx context.Context, state string) ([]Job, error) {
	rows, e := q.DB.QueryContext(ctx, `SELECT id,revision,kind,state,'null',attempt,maximum,priority,due,lease FROM queueguard_jobs WHERE $1='' OR state=$1 ORDER BY id DESC LIMIT 100`, state)
	if e != nil {
		return nil, e
	}
	defer func() { _ = rows.Close() }()
	jobs := []Job{}
	for rows.Next() {
		j, e := read(rows)
		if e != nil {
			return nil, e
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}
