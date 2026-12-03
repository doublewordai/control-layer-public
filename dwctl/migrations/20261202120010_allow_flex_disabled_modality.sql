-- rollback-floor: c152628a74175feb807190126671ed3a6bf5317b
-- rollback-floor-reason: widens a check constraint only; earlier images ignore the new value, so the floor is unchanged
-- Let an organization switch off the flex service tier on its own, alongside
-- realtime and batch. Widens the check from migration 156: every existing row
-- already satisfies it. NOT VALID skips the scan of existing rows, so the
-- ACCESS EXCLUSIVE lock is only held for the catalog change; the following
-- migration validates it. A release that predates `flex` ignores the value
-- when it reads the column (`ModalitySet::from_db`), so a rollout in flight
-- or a rollback stays safe.
SET LOCAL lock_timeout = '5s';

ALTER TABLE users DROP CONSTRAINT users_disabled_modalities_known;

ALTER TABLE users
    ADD CONSTRAINT users_disabled_modalities_known
    CHECK (disabled_modalities <@ ARRAY['realtime', 'batch', 'flex']::TEXT[]) NOT VALID;

COMMENT ON COLUMN users.disabled_modalities IS
    'Organizations only: product surfaces an owner has switched off for every key the organization owns. Values: realtime (inference endpoints under /ai/v1, including the background tier), flex (the flex service tier), batch (Files and Batches API). Empty means everything is allowed. Operator-held restrictions live in config (account_policies), not here.';
