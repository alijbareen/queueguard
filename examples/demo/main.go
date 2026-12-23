// Demo runs one job in an isolated development queue.
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	q "github.com/alijbareen/queueguard"
	"os"
	"time"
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
	id, e := queue.Enqueue(ctx, "demo", "hello", q.Options{MaxAttempts: 2})
	if e != nil {
		panic("enqueue failed; migrate first")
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
	if e != nil || ctx.Err() == context.DeadlineExceeded {
		panic("demo failed")
	}
}
