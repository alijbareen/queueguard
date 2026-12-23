// Demo runs one job in an isolated development queue.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	q "github.com/alijbareen/queueguard/v2"
)

func main() {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		panic("set DATABASE_URL")
	}
	db, e := sql.Open("postgres", dsn)
	if e != nil {
		panic("database configuration failed")
	}
	defer func() { _ = db.Close() }()
	queue := q.Queue{DB: db}
	ctx, stop := context.WithTimeout(context.Background(), 15*time.Second)
	defer stop()
	var id int64
	switch len(os.Args) {
	case 1:
		id, e = queue.Enqueue(ctx, "demo", "hello", q.Options{MaxAttempts: 2})
		if e != nil {
			panic("enqueue failed; migrate first")
		}
	case 2:
		id, e = strconv.ParseInt(os.Args[1], 10, 64)
		if e != nil || id <= 0 {
			panic("expected a positive replayed job ID")
		}
	default:
		panic("usage: demo [replayed-job-id]")
	}
	fmt.Println("job", id)
	e = queue.Run(ctx, q.Config{Worker: "demo"}, func(_ context.Context, j q.Job) error {
		if j.Kind != "demo" {
			return errors.New("unknown kind")
		}
		if j.ID == id && j.Attempt == 2 {
			stop()
		}
		if j.Attempt == 1 || os.Getenv("DEMO_FAIL") == "1" {
			return errors.New("example upstream returned 503")
		}
		return nil
	})
	// Run drains the final acknowledgment before returning. Verify it committed.
	verify, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	snapshot, inspectErr := queue.Inspect(verify, id)
	var result struct{ State string }
	want := "done"
	if os.Getenv("DEMO_FAIL") == "1" {
		want = "dead"
	}
	if e != nil || ctx.Err() == context.DeadlineExceeded || inspectErr != nil || json.Unmarshal(snapshot, &result) != nil || result.State != want {
		panic("demo failed")
	}
}
