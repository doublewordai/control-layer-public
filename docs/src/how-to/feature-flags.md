# Control Feature Flags

A feature flag turns one feature on for everyone or for one account. This page
shows how to add a flag, read it, change it, and remove it.

The database stores two things:

- `feature_flags` holds each flag's name, description, and global default.
- `user_feature_flags` holds an account's explicit override.

An account with no override follows the global default. An override of `true`
grants the flag and an override of `false` revokes it, whatever the global
default is.

## Add a flag

Add the flag in a migration, with a description and off by default:

```sql
INSERT INTO feature_flags (name, enabled_globally, description)
VALUES ('EXAMPLE_DASHBOARD_NOTICE', false, 'Example flag: shows a notice on the dashboard. No product behaviour.');
```

Use uppercase letters, digits, and underscores. Later migrations and the admin
API change the flag; they do not create it. A flag without a `feature_flags` row
has no global default, and the admin API returns 404 for it.

## Read a flag

In Rust, ask whether the account has the flag:

```rust
let enabled = FeatureFlags::new(&mut conn)
    .has_named_feature(account_id, "EXAMPLE_DASHBOARD_NOTICE")
    .await?;
```

`has_feature` does the same with a typed `FeatureFlag` variant; use it when the
code branches on the flag. SQL callers use the function underneath both:

```sql
SELECT user_has_feature('<account-id>', 'EXAMPLE_DASHBOARD_NOTICE');
```

The check looks at the account override first, then the global default. It
returns false for a missing or deleted account.

In the web app, call the hook:

```tsx
const showNotice = useFeatureFlag("EXAMPLE_DASHBOARD_NOTICE");
```

The app reads the signed-in account's flags from
`GET /admin/api/v1/users/current/flags`.

## Change a flag

Only platform managers can change flags. Every request needs a non-empty
`reason`, which is kept in the audit.

List every flag and its global default:

```http
GET /admin/api/v1/feature-flags
```

Turn the flag on for every account without an override:

```http
PUT /admin/api/v1/feature-flags/EXAMPLE_DASHBOARD_NOTICE
{ "enabled": true, "reason": "show the new dashboard notice" }
```

Read one account's effective flags and where each value came from:

```http
GET /admin/api/v1/users/<account-id>/flags
```

Grant or revoke the flag for one account:

```http
PUT /admin/api/v1/users/<account-id>/flags/EXAMPLE_DASHBOARD_NOTICE
{ "enabled": true, "reason": "pilot account" }
```

Send `"enabled": null` to clear the override. The account then follows the
global default again.

Each accepted change writes a row to `feature_flag_changes` with the actor,
time, reason, old value, and new value.

## Remove a flag

Remove the code that reads the flag first. Then add a migration that deletes the
flag and its overrides:

```sql
DELETE FROM user_feature_flags WHERE feature_flag = 'EXAMPLE_DASHBOARD_NOTICE';
DELETE FROM feature_flags WHERE name = 'EXAMPLE_DASHBOARD_NOTICE';
```

Audit rows stay, because `feature_flag_changes` has no foreign keys.
