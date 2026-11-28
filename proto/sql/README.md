# proto/sql

`runner_fixture.sql` builds, in an empty PostgreSQL 16 database, the part of the core's schema a session runner touches: the role `cb_runner`, `accounts` with only the columns a runner may read, `inbox`, `history_blobs` and `device_store` with the core's columns, defaults, checks, grants and row-level security, the inbox cap (`53400`), `inbox_backlog()`, `runner_logins` with `cb_runner_tenant()` and `cb_runner_account()`, the lease (`runner_leases`, `cb_runner_lease()`, `cb_runner_release()`), and no advisory locks or `pg_notify` for `cb_runner`.

```
psql "$SUPERUSER_URL" -v ON_ERROR_STOP=1 -f proto/sql/runner_fixture.sql
psql "$SUPERUSER_URL" -c "SELECT cb_fixture_account('ten_00000000000000a1', 'acc_00000000000000a1', 'cbr_00000000000000a1', '<32+ chars of [A-Za-z0-9_-]>', p_wrapped_key => '\x…')"
```

`cb_fixture_account(p_tenant_id, p_account_id, p_role, p_password, p_channel => 'wa', p_expected_number => '15550100001', p_wrapped_key => NULL, p_sandbox => false)` creates the tenant (if needed), the account and its login; connect as that role to run the statements of `docs/engineering/runner-contract.md`. The core's test `core/migrations/fixture_integration_test.go` fails when this file and the real migrations disagree for `cb_runner`.
