-- rollback-floor: c152628a74175feb807190126671ed3a6bf5317b
-- rollback-floor-reason: Additive tables plus one seeded example flag; previous images do not read feature_flags.
-- Feature flags can apply to every account (a global default) as well as to one
-- account through user_feature_flags. An account row is an explicit override:
-- enabled = true grants the flag, enabled = false revokes it even when the
-- global default is on, and no row inherits the global default. FLAGS ARE
-- CREATED HERE, in migrations, with a description and default off; the admin
-- API changes only flags that already have a row.
SET LOCAL lock_timeout = '5s';

CREATE TABLE feature_flags (
    name TEXT PRIMARY KEY CHECK (name ~ '^[A-Z][A-Z0-9_]*$'),
    enabled_globally BOOLEAN NOT NULL DEFAULT false,
    description TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER feature_flags_updated_at
    BEFORE UPDATE ON feature_flags
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();

-- The same channel and payload as user_feature_flags, so the gateway cache
-- reloads when a global default changes.
CREATE TRIGGER feature_flags_notify
    AFTER INSERT OR UPDATE OR DELETE ON feature_flags
    FOR EACH STATEMENT EXECUTE FUNCTION notify_config_change();

INSERT INTO feature_flags (name, enabled_globally, description)
VALUES (
    'EXAMPLE_DASHBOARD_NOTICE',
    false,
    'Example flag: shows a notice on the dashboard. No product behaviour.'
);

-- One row for each global or account flag decision made through the admin API:
-- who, when, why, and the state before and after. No foreign keys, so the audit
-- outlives the account or the global row it describes.
CREATE TABLE feature_flag_changes (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    scope TEXT NOT NULL CONSTRAINT chk_feature_flag_changes_scope CHECK (scope IN ('global', 'account')),
    action TEXT NOT NULL CONSTRAINT chk_feature_flag_changes_action CHECK (action IN ('set', 'clear')),
    flag_name TEXT NOT NULL CONSTRAINT chk_feature_flag_changes_flag_name CHECK (flag_name ~ '^[A-Z][A-Z0-9_]*$'),
    -- NULL for a global change; the account id for an account override.
    account_id UUID,
    -- For a global change these are the global state. For an account change
    -- they are the stored override, where NULL means "no row, inherit global".
    old_enabled BOOLEAN,
    new_enabled BOOLEAN,
    reason TEXT NOT NULL CONSTRAINT chk_feature_flag_changes_reason CHECK (length(btrim(reason)) > 0),
    changed_by UUID NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_feature_flag_changes_scope_account CHECK ((scope = 'global') = (account_id IS NULL))
);

COMMENT ON TABLE feature_flag_changes IS
  'Audit of feature flag changes made through the admin API: who, when, why, and the override or global state before and after.';
COMMENT ON COLUMN feature_flag_changes.changed_by IS
  'The user who made the change. Not a foreign key, so the audit outlives the user.';

CREATE INDEX idx_feature_flag_changes_flag
    ON feature_flag_changes (flag_name, changed_at DESC);
CREATE INDEX idx_feature_flag_changes_account
    ON feature_flag_changes (account_id, changed_at DESC)
    WHERE account_id IS NOT NULL;

-- Account rows override; only an absent row falls back to the global default.
-- Soft-deleted or nonexistent accounts still have no features. Keep the
-- signature: admission, routing, and batch code call this function.
CREATE OR REPLACE FUNCTION user_has_feature(account_id UUID, flag_name TEXT)
RETURNS BOOLEAN LANGUAGE SQL STABLE AS $$
    SELECT EXISTS (
        SELECT 1 FROM users u
        WHERE u.id = account_id AND NOT u.is_deleted
    ) AND COALESCE(
        (
            SELECT f.enabled
            FROM user_feature_flags f
            WHERE f.user_id = account_id AND f.feature_flag = flag_name
        ),
        (
            SELECT g.enabled_globally
            FROM feature_flags g
            WHERE g.name = flag_name
        ),
        false
    );
$$;
