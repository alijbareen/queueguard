CREATE TABLE queueguard_jobs (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 kind text NOT NULL,
 payload jsonb NOT NULL,
 dedup text,
 UNIQUE(kind,dedup),
 priority integer NOT NULL,
 due timestamptz NOT NULL,
 state text NOT NULL DEFAULT 'queued' CHECK(state IN ('queued','running','dead','done','canceled')),
 attempt integer NOT NULL DEFAULT 0,
 maximum integer NOT NULL CHECK(maximum>0),
 revision bigint NOT NULL DEFAULT 0,
 lease timestamptz,
 CHECK ((state='running')=(lease IS NOT NULL))
);
CREATE INDEX queueguard_ready ON queueguard_jobs(priority DESC,due,id) WHERE state='queued';
CREATE INDEX queueguard_expired ON queueguard_jobs(lease) WHERE state='running';
CREATE TABLE queueguard_events (
 job bigint REFERENCES queueguard_jobs ON DELETE CASCADE,
 revision bigint,
 at timestamptz NOT NULL DEFAULT clock_timestamp(),
 attempt integer NOT NULL,
 event text NOT NULL,
 detail text NOT NULL,
 worker text NOT NULL,
 next_due timestamptz,
 PRIMARY KEY(job,revision)
);
