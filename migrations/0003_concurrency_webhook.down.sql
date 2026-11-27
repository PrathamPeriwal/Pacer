DROP TABLE IF EXISTS webhook_deliveries;

ALTER TABLE jobs DROP CONSTRAINT IF EXISTS jobs_concurrency_policy_chk;
ALTER TABLE jobs DROP COLUMN IF EXISTS concurrency_policy;
