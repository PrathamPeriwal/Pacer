-- concurrency_policy: what to do when a job is due again and a previous
-- run for it is still pending or running.
--   allow  -- start another run anyway (the original behavior)
--   forbid -- skip this occurrence and advance next_run_at
-- Default 'allow' so every job created before this migration keeps firing
-- the way it always has.
ALTER TABLE jobs
    ADD COLUMN concurrency_policy TEXT NOT NULL DEFAULT 'allow';

ALTER TABLE jobs
    ADD CONSTRAINT jobs_concurrency_policy_chk
    CHECK (concurrency_policy IN ('allow', 'forbid'));

-- webhook_deliveries: the idempotency record for a run whose payload posts
-- to a URL. run_id is the key, matching the Idempotency-Key header the
-- worker sends. delivered_at stays NULL until the POST succeeds, so a
-- crash between the POST and this update is retried (the receiver is
-- expected to collapse a repeated key); a retry after delivered_at is set
-- does not POST again.
CREATE TABLE webhook_deliveries (
    run_id       BIGINT PRIMARY KEY REFERENCES job_runs (id) ON DELETE CASCADE,
    url          TEXT NOT NULL,
    delivered_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
