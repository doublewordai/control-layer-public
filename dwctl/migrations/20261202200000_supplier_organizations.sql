-- Supplier portal organization-to-supplier mapping.
-- Enforces 1:1 ownership between a Doubleword organization (users row with
-- user_type = 'organization') and a ClickHouse supplier identifier.
SET LOCAL lock_timeout = '5s';

CREATE TABLE supplier_organizations (
    organization_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    supplier_name TEXT NOT NULL UNIQUE,
    show_revenue BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TRIGGER supplier_organizations_updated_at
    BEFORE UPDATE ON supplier_organizations
    FOR EACH ROW EXECUTE FUNCTION update_updated_at_column();
