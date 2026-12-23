// Command queueguard manages a queue using DATABASE_URL.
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

const usage = `queueguard migrate | stats
queueguard jobs list [STATE] | inspect ID | retry ID REVISION | cancel ID REVISION
queueguard dead-letter list | replay ID REVISION
Set DATABASE_URL. Mutations require the revision returned by inspect.`

var errInvalid = errors.New("invalid arguments")

func execute(ctx context.Context, a []string, db q.Queue) (any, error) {
	switch len(a) {
	case 1:
		switch a[0] {
		case "migrate":
			return "schema ready", db.Migrate(ctx)
		case "stats":
			return db.Stats(ctx)
		}
	case 2:
		if a[1] == "list" {
			switch a[0] {
			case "jobs":
				return db.List(ctx, "")
			case "dead-letter":
				return db.List(ctx, "dead")
			}
		}
	case 3, 4:
		if a[0] == "jobs" && a[1] == "list" && len(a) == 3 {
			return db.List(ctx, a[2])
		}
		id, e := strconv.ParseInt(a[2], 10, 64)
		if e != nil || id <= 0 {
			return nil, errInvalid
		}
		if len(a) == 3 {
			if a[0] == "jobs" && a[1] == "inspect" {
				return db.Inspect(ctx, id)
			}
		} else {
			rev, e := strconv.ParseInt(a[3], 10, 64)
			if e != nil || rev < 0 {
				return nil, errInvalid
			}
			if (a[0] == "jobs" && (a[1] == "retry" || a[1] == "cancel")) || (a[0] == "dead-letter" && a[1] == "replay") {
				return "applied", db.Action(ctx, id, rev, a[1])
			}
		}
	}
	return nil, errInvalid
}

func main() {
	a := os.Args[1:]
	if len(a) == 0 || a[0] == "--help" || a[0] == "-h" {
		fmt.Println(usage)
		return
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL required")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, e := sql.Open("postgres", dsn)
	var out any
	if e == nil {
		out, e = execute(ctx, a, q.Queue{DB: db})
		_ = db.Close()
	}
	if e != nil {
		switch {
		case errors.Is(e, errInvalid):
			fmt.Fprintln(os.Stderr, usage)
		case errors.Is(e, q.ErrConflict):
			fmt.Fprintln(os.Stderr, q.ErrConflict)
		case errors.Is(e, sql.ErrNoRows):
			fmt.Fprintln(os.Stderr, "job not found")
		default:
			fmt.Fprintln(os.Stderr, "database operation failed; check connectivity, permissions and migrations")
		}
		os.Exit(1)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if enc.Encode(out) != nil {
		os.Exit(1)
	}
}
