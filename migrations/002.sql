-- Old unscoped workers must fail closed after the upgrade.
ALTER TABLE queueguard_jobs RENAME TO queueguard_tasks;
ALTER TABLE queueguard_tasks
  ADD COLUMN queue text NOT NULL DEFAULT 'default' CHECK (queue <> ''),
  DROP CONSTRAINT queueguard_jobs_kind_dedup_key,
  ADD UNIQUE(queue,kind,dedup);
DROP INDEX queueguard_ready;
DROP INDEX queueguard_expired;
CREATE INDEX queueguard_ready ON queueguard_tasks(queue,priority DESC,due,id) WHERE state='queued';
CREATE INDEX queueguard_expired ON queueguard_tasks(queue,lease) WHERE state='running';
CREATE INDEX queueguard_page ON queueguard_tasks(queue,id DESC);
CREATE INDEX queueguard_state_page ON queueguard_tasks(queue,state,id DESC);
