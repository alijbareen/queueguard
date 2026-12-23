package queueguard

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestDiagnostics(t *testing.T) {
	q := database(t)
	ctx := t.Context()
	c := Config{Worker: "mail"}
	check(t, c.defaults())
	var id int64
	for _, event := range []string{"panic", "failed", "failed"} {
		var err error
		id, err = q.Enqueue(ctx, "email", nil, Options{MaxAttempts: 1})
		check(t, err)
		j, err := q.claim(ctx, c)
		check(t, err)
		check(t, q.finish(ctx, c, j, event, "redacted error"))
	}
	groups, err := q.Failures(ctx)
	check(t, err)
	if len(groups) != 2 || groups[0].Count != 2 || groups[0].ExampleID != id || groups[0].Event != "failed_dead" || groups[1].Event != "panic_dead" {
		t.Fatal(groups)
	}
	other := Queue{DB: q.DB, Name: "reports"}
	empty, err := other.Failures(ctx)
	check(t, err)
	if len(empty) != 0 {
		t.Fatal(empty)
	}
	events, err := other.History(ctx, id, 0, 1)
	check(t, err)
	if len(events) != 0 {
		t.Fatal(events)
	}
	check(t, q.Action(ctx, id, 2, "replay"))
	groups, err = q.Failures(ctx)
	check(t, err)
	if len(groups) != 2 || groups[0].Count != 1 || groups[0].ExampleID == id {
		t.Fatal(groups)
	}
	events, err = q.History(ctx, id, 0, 2)
	check(t, err)
	if len(events) != 2 || events[0].NextDue == nil || events[0].Event != "replay" || events[1].Worker != "mail" || events[1].Detail != "redacted error" {
		t.Fatal(events)
	}
	events, err = q.History(ctx, id, events[1].Revision, 2)
	check(t, err)
	if len(events) != 1 || events[0].Event != "claimed" {
		t.Fatal(events)
	}
	if _, err = q.History(ctx, id, 0, 501); err == nil {
		t.Fatal("unbounded history request")
	}
}

func TestMetricEscaping(t *testing.T) {
	q := database(t)
	q.Name = "mail\n\"\\"
	w := httptest.NewRecorder()
	q.Metrics(w, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(w.Body.String(), `queue="mail\n\"\\"`) {
		t.Fatal(w.Body.String())
	}
}
