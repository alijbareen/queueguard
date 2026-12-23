// Command queueguard manages a queue using DATABASE_URL.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"time"

	q "github.com/alijbareen/queueguard/v2"
)

const usage = `QueueGuard v2 · PostgreSQL job operations

Usage: queueguard [--queue NAME] [--before N] [--limit N] COMMAND

  migrate                         upgrade the entire schema
  stats                           count jobs in this queue
  jobs list [STATE]               newest jobs first
  jobs inspect ID                 snapshot and full history
  jobs history ID                 newest transitions first
  jobs retry ID REVISION          make a pending retry due now
  jobs cancel ID REVISION         fence an active or queued job
  dead-letter list                list exhausted jobs
  dead-letter summary             group failures by kind and terminal event
  dead-letter replay ID REVISION  reset the attempt budget

Set DATABASE_URL. Queue defaults to default. Place flags before the command.
List and history accept --limit 1..500 (default 100). Pass the last ID
(list) or revision (history) to --before for the next page.`

var errInvalid = errors.New("invalid arguments")

func execute(ctx context.Context, a []string, db q.Queue) (any, error) {
	flags := flag.NewFlagSet("queueguard", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	name := flags.String("queue", "default", "")
	before := flags.Int64("before", 0, "")
	limit := flags.Int("limit", 100, "")
	if flags.Parse(a) != nil || *name == "" || *before < 0 || *limit < 1 || *limit > 500 {
		return nil, errInvalid
	}
	a = flags.Args()
	paged := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name != "queue" {
			paged = true
		}
	})
	if paged && (len(a) < 2 || (a[1] != "list" && a[1] != "history")) {
		return nil, errInvalid
	}
	db.Name = *name
	switch len(a) {
	case 1:
		switch a[0] {
		case "migrate":
			if flags.NFlag() > 0 {
				return nil, errInvalid
			}
			return "schema ready", db.Migrate(ctx)
		case "stats":
			return db.Stats(ctx)
		}
	case 2:
		if a[0] == "dead-letter" && a[1] == "summary" {
			return db.Failures(ctx)
		}
		if a[1] == "list" {
			switch a[0] {
			case "jobs":
				return db.Page(ctx, "", *before, *limit)
			case "dead-letter":
				return db.Page(ctx, "dead", *before, *limit)
			}
		}
	case 3, 4:
		if a[0] == "jobs" && a[1] == "list" && len(a) == 3 {
			switch a[2] {
			case "queued", "running", "dead", "done", "canceled":
				return db.Page(ctx, a[2], *before, *limit)
			}
			return nil, errInvalid
		}
		id, e := strconv.ParseInt(a[2], 10, 64)
		if e != nil || id <= 0 {
			return nil, errInvalid
		}
		if len(a) == 3 {
			if a[0] == "jobs" && a[1] == "history" {
				return db.History(ctx, id, *before, *limit)
			}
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
