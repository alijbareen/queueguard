# 002 · Preserve evidence on replay

Accepted for 0.1. Overwriting a last-error column loses the sequence of failures. Copying dead jobs to new rows splits their history and complicates unique keys.

Store events under (job, revision) in the same transaction as the state update. Read both in one statement for a consistent snapshot. Require the observed revision for manual actions. Two operators racing to replay cannot both consume the same revision. Retaining rows increases storage and keeps deduplication keys reserved. Deleting a job also deletes its history.
