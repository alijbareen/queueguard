package queueguard

import (
	"context"
	"errors"
	"time"
)

// FailureGroup identifies dead jobs by kind and terminal event without
// exposing payloads or potentially sensitive handler error strings.
type FailureGroup struct {
	Kind      string
	Event     string
	Count     int64
	Latest    time.Time
	ExampleID int64
}

// Failures groups currently dead jobs. ExampleID is the most recent failure
// in each group, suitable for a subsequent Inspect call.
func (q Queue) Failures(ctx context.Context) ([]FailureGroup, error) {
	rows, err := q.DB.QueryContext(ctx, `WITH failures AS (
 SELECT j.kind,e.event,e.at,j.id,count(*) OVER (PARTITION BY j.kind,e.event) AS n
 FROM queueguard_tasks j JOIN queueguard_events e ON e.job=j.id AND e.revision=j.revision
 WHERE j.queue=$1 AND j.state='dead'
 ), latest AS (
 SELECT DISTINCT ON(kind,event) * FROM failures ORDER BY kind,event,at DESC,id DESC
 ) SELECT kind,event,n,at,id FROM latest ORDER BY n DESC,kind,event`, q.name())
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	groups := []FailureGroup{}
	for rows.Next() {
		var g FailureGroup
		if err = rows.Scan(&g.Kind, &g.Event, &g.Count, &g.Latest, &g.ExampleID); err != nil {
			return nil, err
		}
		groups = append(groups, g)
	}
	return groups, rows.Err()
}

// History returns newest events first, with an exclusive revision cursor.
// A zero cursor starts at the most recent event. Unknown IDs return no events.
func (q Queue) History(ctx context.Context, id, before int64, limit int) ([]Event, error) {
	if id <= 0 || before < 0 || limit < 1 || limit > 500 {
		return nil, errors.New("invalid history bounds")
	}
	rows, err := q.DB.QueryContext(ctx, `SELECT e.revision,e.at,e.attempt,e.event,e.detail,e.worker,e.next_due
 FROM queueguard_events e JOIN queueguard_tasks j ON j.id=e.job
 WHERE j.queue=$1 AND j.id=$2 AND ($3::bigint=0 OR e.revision<$3)
 ORDER BY e.revision DESC LIMIT $4`, q.name(), id, before, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	events := []Event{}
	for rows.Next() {
		var e Event
		if err = rows.Scan(&e.Revision, &e.At, &e.Attempt, &e.Event, &e.Detail, &e.Worker, &e.NextDue); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// Event is one committed state transition. Heartbeats do not create events.
type Event struct {
	Revision              int64
	At                    time.Time
	Attempt               int
	Event, Detail, Worker string
	NextDue               *time.Time
}
