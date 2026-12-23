package queueguard

import (
	"database/sql"
	"strings"
	"testing"
)

func TestUpgrade(t *testing.T) {
	q := database(t)
	ctx := t.Context()
	// Rebuild only this test's disposable schema from the shipped 001 migration.
	_, e := q.DB.ExecContext(ctx, `DROP TABLE queueguard_events,queueguard_tasks;
 DELETE FROM queueguard_versions WHERE version=2;`+initial+`
 INSERT INTO queueguard_jobs(kind,payload,dedup,priority,due,state,attempt,maximum,revision)
 VALUES('invoice','42','key',1,now(),'dead',1,1,1);
 INSERT INTO queueguard_events(job,revision,attempt,event,detail,worker)
 VALUES(1,1,1,'failed_dead','legacy failure','old');`)
	check(t, e)
	check(t, q.Migrate(ctx))
	check(t, q.Migrate(ctx))
	b, e := q.Inspect(ctx, 1)
	check(t, e)
	if !strings.Contains(string(b), "legacy failure") {
		t.Fatal(string(b))
	}
	id, e := q.Enqueue(ctx, "invoice", 43, Options{Key: "key"})
	check(t, e)
	if id != 1 {
		t.Fatal("dedup key lost")
	}
	check(t, q.Action(ctx, id, 1, "replay"))
	c := Config{}
	check(t, c.defaults())
	j, e := q.claim(ctx, c)
	check(t, e)
	if j.Queue != "default" || string(j.Payload) != "42" || j.Revision != 3 {
		t.Fatal(j)
	}
	_, e = q.DB.ExecContext(ctx, "INSERT INTO queueguard_versions VALUES(3)")
	check(t, e)
	if q.Migrate(ctx) == nil {
		t.Fatal("accepted a future schema")
	}
}

func TestQueueBoundaries(t *testing.T) {
	ctx := t.Context()
	a := database(t)
	b := Queue{DB: a.DB, Name: "exports"}
	opts := Options{Key: "one"}
	id, e := a.Enqueue(ctx, "same", nil, opts)
	check(t, e)
	tx, e := a.DB.BeginTx(ctx, nil)
	check(t, e)
	other, e := b.EnqueueTx(ctx, tx, "same", nil, opts)
	check(t, e)
	check(t, tx.Commit())
	if id == other {
		t.Fatal("dedup crossed queues")
	}
	if _, e = a.Inspect(ctx, other); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	if e = b.Action(ctx, id, 0, "cancel"); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	c := Config{}
	check(t, c.defaults())
	j, e := b.claim(ctx, c)
	check(t, e)
	if j.ID != other || j.Queue != b.Name {
		t.Fatal(j)
	}
	if e = a.finish(ctx, c, j, "done", ""); e != sql.ErrNoRows {
		t.Fatal(e)
	}
	_, e = b.DB.ExecContext(ctx, "UPDATE queueguard_tasks SET lease=now() WHERE id=$1", other)
	check(t, e)
	own, e := a.claim(ctx, c)
	check(t, e)
	if own.ID != id {
		t.Fatal(own)
	}
	counts, e := b.Stats(ctx)
	check(t, e)
	if len(counts) != 1 || counts["running"] != 1 {
		t.Fatal(counts)
	}
	newest, e := a.Enqueue(ctx, "more", nil, Options{})
	check(t, e)
	page, e := a.Page(ctx, "", 0, 1)
	check(t, e)
	if len(page) != 1 || page[0].ID != newest {
		t.Fatal(page)
	}
	page, e = a.Page(ctx, "", newest, 5)
	check(t, e)
	if len(page) != 1 || page[0].ID != id {
		t.Fatal(page)
	}
	if _, e = a.Page(ctx, "", -1, 1); e == nil {
		t.Fatal("negative cursor")
	}
}
