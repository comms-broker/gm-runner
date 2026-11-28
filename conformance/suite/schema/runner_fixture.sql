-- SPDX-License-Identifier: Apache-2.0

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'cb_runner') THEN
        CREATE ROLE cb_runner NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO cb_runner;
ALTER DEFAULT PRIVILEGES REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;

CREATE FUNCTION app_tenant_id() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE
AS $$ SELECT nullif(pg_catalog.current_setting('app.tenant_id', true), '') $$;

CREATE FUNCTION app_account_id() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE
AS $$ SELECT nullif(pg_catalog.current_setting('app.account_id', true), '') $$;

REVOKE ALL ON FUNCTION app_tenant_id(), app_account_id() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION app_tenant_id(), app_account_id() TO cb_runner;

CREATE TABLE tenants (
    id text PRIMARY KEY CHECK (id ~ '^ten_[0-9a-f]{16}$')
);

CREATE TABLE accounts (
    id text PRIMARY KEY CHECK (id ~ '^acc_[0-9a-f]{16}$'),
    tenant_id text NOT NULL REFERENCES tenants (id) ON DELETE CASCADE,
    channel text NOT NULL CHECK (channel IN ('wa', 'gm', 'wa_cloud', 'rbm')),
    expected_number text CHECK (expected_number ~ '^[1-9][0-9]{6,14}$'),
    sandbox boolean NOT NULL DEFAULT false,
    wrapped_key bytea CHECK (length(wrapped_key) BETWEEN 32 AND 4096),
    UNIQUE (tenant_id, id),
    CHECK (channel IN ('wa_cloud', 'rbm') OR expected_number IS NOT NULL)
);

CREATE TABLE runner_logins (
    role_name name PRIMARY KEY,
    tenant_id text NOT NULL,
    account_id text NOT NULL UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    rotated_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE FUNCTION cb_runner_tenant() RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$ SELECT tenant_id FROM runner_logins WHERE role_name = session_user $$;

CREATE FUNCTION cb_runner_account() RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$ SELECT account_id FROM runner_logins WHERE role_name = session_user $$;

REVOKE ALL ON FUNCTION cb_runner_tenant(), cb_runner_account() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION cb_runner_tenant(), cb_runner_account() TO cb_runner;

CREATE TABLE device_store (
    tenant_id text NOT NULL,
    account_id text NOT NULL,
    bucket text NOT NULL CHECK (bucket ~ '^[A-Za-z0-9_.:-]{1,64}$'),
    key bytea NOT NULL CHECK (length(key) = 32),
    value bytea NOT NULL CHECK (length(value) >= 33),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, bucket, key),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE TABLE inbox (
    tenant_id text NOT NULL,
    account_id text NOT NULL,
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    received_at timestamptz NOT NULL DEFAULT now(),
    payload bytea NOT NULL CHECK (length(payload) >= 33),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    quarantined boolean NOT NULL DEFAULT false,
    last_error text CHECK (length(last_error) <= 2000),
    CONSTRAINT inbox_payload_size CHECK (octet_length(payload) BETWEEN 30 AND 1048576),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX inbox_backlog ON inbox (account_id, seq) WHERE NOT quarantined;

CREATE FUNCTION cb_inbox_assert_owner() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF NOT row_security_active(TG_RELID) THEN
        RETURN NEW;
    END IF;
    IF pg_has_role('cb_runner', 'MEMBER') THEN
        IF NEW.tenant_id IS DISTINCT FROM cb_runner_tenant() OR NEW.account_id IS DISTINCT FROM cb_runner_account() THEN
            RAISE EXCEPTION 'new row violates row-level security policy for table "inbox"'
                USING ERRCODE = 'insufficient_privilege';
        END IF;
    ELSIF NEW.tenant_id IS DISTINCT FROM app_tenant_id() THEN
        RAISE EXCEPTION 'new row violates row-level security policy for table "inbox"'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION cb_inbox_cap() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM inbox
        WHERE account_id = NEW.account_id AND NOT quarantined
        ORDER BY seq
        OFFSET 4999 LIMIT 1
    ) THEN
        RAISE EXCEPTION 'inbox backlog of account % is at the cap of 5000 rows', NEW.account_id
            USING ERRCODE = 'configuration_limit_exceeded';
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION inbox_backlog(p_account_id text) RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
    SELECT count(*)
    FROM inbox
    WHERE account_id = p_account_id
        AND NOT quarantined
        AND CASE
            WHEN pg_has_role(session_user, 'cb_runner', 'MEMBER')
                AND NOT (SELECT r.rolsuper FROM pg_roles r WHERE r.rolname = session_user)
            THEN tenant_id = cb_runner_tenant() AND account_id = cb_runner_account()
            ELSE tenant_id = app_tenant_id() AND (app_account_id() IS NULL OR account_id = app_account_id())
        END
$$;

REVOKE ALL ON FUNCTION cb_inbox_assert_owner(), cb_inbox_cap(), inbox_backlog(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION inbox_backlog(text) TO cb_runner;

CREATE TRIGGER inbox_assert_tenant BEFORE INSERT ON inbox
FOR EACH ROW EXECUTE FUNCTION cb_inbox_assert_owner();

CREATE TRIGGER inbox_cap BEFORE INSERT ON inbox
FOR EACH ROW EXECUTE FUNCTION cb_inbox_cap();

CREATE TABLE history_blobs (
    tenant_id text NOT NULL,
    account_id text NOT NULL,
    blob_id text NOT NULL,
    object_key text NOT NULL,
    format text NOT NULL CHECK (format = 'cb-history-v1'),
    sync_type text CHECK (sync_type ~ '^[A-Za-z0-9_]{1,64}$'),
    request_id text CHECK (length(request_id) BETWEEN 1 AND 128),
    received_at timestamptz NOT NULL DEFAULT now(),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    processed_at timestamptz,
    quarantined boolean NOT NULL DEFAULT false,
    last_error text CHECK (length(last_error) <= 2000),
    PRIMARY KEY (account_id, blob_id),
    CONSTRAINT history_blobs_blob_id_check CHECK (blob_id ~ '^[A-Za-z0-9_-][A-Za-z0-9._-]{0,127}$'),
    CONSTRAINT history_blobs_object_key
        CHECK (object_key = 'tenants/' || tenant_id || '/accounts/' || account_id || '/history/' || blob_id),
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE TABLE runner_leases (
    tenant_id text NOT NULL,
    account_id text PRIMARY KEY,
    instance text NOT NULL CHECK (instance ~ '^[0-9a-f]{16,64}$'),
    epoch bigint NOT NULL CHECK (epoch >= 1),
    renewed_at timestamptz NOT NULL,
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE FUNCTION cb_runner_lease(p_instance text) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_tenant text := cb_runner_tenant();
    v_account text := cb_runner_account();
    v_epoch bigint;
BEGIN
    IF v_account IS NULL THEN
        RAISE EXCEPTION 'this login is bound to no account' USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF p_instance IS NULL OR p_instance !~ '^[0-9a-f]{16,64}$' THEN
        RAISE EXCEPTION 'a runner instance id is 16 to 64 lowercase hexadecimal digits'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    INSERT INTO runner_leases AS l (tenant_id, account_id, instance, epoch, renewed_at)
    VALUES (v_tenant, v_account, p_instance, 1, clock_timestamp())
    ON CONFLICT (account_id) DO UPDATE
        SET instance = EXCLUDED.instance,
            epoch = l.epoch + CASE WHEN l.instance = EXCLUDED.instance THEN 0 ELSE 1 END,
            renewed_at = clock_timestamp()
        WHERE l.instance = EXCLUDED.instance OR l.renewed_at < clock_timestamp() - interval '30 seconds'
    RETURNING l.epoch INTO v_epoch;
    IF v_epoch IS NULL THEN
        RAISE EXCEPTION 'another runner instance holds the lease of this account'
            USING ERRCODE = 'lock_not_available';
    END IF;
    RETURN v_epoch;
END
$$;

CREATE FUNCTION cb_runner_release(p_instance text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_account text := cb_runner_account();
BEGIN
    IF v_account IS NULL THEN
        RAISE EXCEPTION 'this login is bound to no account' USING ERRCODE = 'insufficient_privilege';
    END IF;
    UPDATE runner_leases SET renewed_at = '-infinity'
    WHERE account_id = v_account AND instance = p_instance AND renewed_at > '-infinity';
    RETURN FOUND;
END
$$;

REVOKE ALL ON FUNCTION cb_runner_lease(text), cb_runner_release(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION cb_runner_lease(text), cb_runner_release(text) TO cb_runner;

ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
ALTER TABLE runner_logins ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_store ENABLE ROW LEVEL SECURITY;
ALTER TABLE inbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE history_blobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE runner_leases ENABLE ROW LEVEL SECURITY;

CREATE POLICY cb_runner_account ON accounts TO cb_runner
    USING (tenant_id = (SELECT cb_runner_tenant()) AND id = (SELECT cb_runner_account()));
CREATE POLICY cb_runner_account ON device_store TO cb_runner
    USING (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()))
    WITH CHECK (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()));
CREATE POLICY cb_runner_account ON inbox TO cb_runner
    USING (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()))
    WITH CHECK (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()));
CREATE POLICY cb_runner_account ON history_blobs TO cb_runner
    USING (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()))
    WITH CHECK (tenant_id = (SELECT cb_runner_tenant()) AND account_id = (SELECT cb_runner_account()));

REVOKE ALL ON tenants, accounts, runner_logins, device_store, inbox, history_blobs, runner_leases FROM PUBLIC;
GRANT SELECT (id, tenant_id, channel, expected_number, wrapped_key, sandbox) ON accounts TO cb_runner;
GRANT SELECT, INSERT, UPDATE, DELETE ON device_store TO cb_runner;
GRANT INSERT (tenant_id, account_id, payload) ON inbox TO cb_runner;
GRANT INSERT (tenant_id, account_id, blob_id, object_key, format, sync_type, request_id) ON history_blobs TO cb_runner;

DO $$
DECLARE
    f regprocedure;
BEGIN
    FOR f IN
        SELECT p.oid::regprocedure FROM pg_catalog.pg_proc p
        WHERE p.pronamespace = 'pg_catalog'::regnamespace
            AND (p.proname ~ '^pg_(try_)?advisory_' OR p.proname = 'pg_notify')
    LOOP
        EXECUTE format('REVOKE EXECUTE ON FUNCTION %s FROM PUBLIC', f);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO %I', f, current_user);
    END LOOP;
END
$$;

CREATE FUNCTION cb_fixture_account(
    p_tenant_id text,
    p_account_id text,
    p_role name,
    p_password text,
    p_channel text DEFAULT 'wa',
    p_expected_number text DEFAULT '15550100001',
    p_wrapped_key bytea DEFAULT NULL,
    p_sandbox boolean DEFAULT false
) RETURNS name
LANGUAGE plpgsql
SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
    IF p_password IS NULL OR p_password !~ '^[A-Za-z0-9_-]{32,128}$' THEN
        RAISE EXCEPTION 'a runner login password is 32 to 128 characters of A-Z, a-z, 0-9, _ and -'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    INSERT INTO tenants (id) VALUES (p_tenant_id) ON CONFLICT DO NOTHING;
    INSERT INTO accounts (id, tenant_id, channel, expected_number, sandbox, wrapped_key)
    VALUES (p_account_id, p_tenant_id, p_channel, p_expected_number, p_sandbox, p_wrapped_key);
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = p_role) THEN
        EXECUTE format('ALTER ROLE %I WITH LOGIN INHERIT CONNECTION LIMIT 4 PASSWORD %L', p_role, p_password);
        EXECUTE format('GRANT cb_runner TO %I', p_role);
    ELSE
        EXECUTE format(
            'CREATE ROLE %I WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS INHERIT '
            'CONNECTION LIMIT 4 PASSWORD %L IN ROLE cb_runner', p_role, p_password);
    END IF;
    EXECUTE format('ALTER ROLE %I SET statement_timeout = %L', p_role, '30s');
    EXECUTE format('ALTER ROLE %I SET idle_in_transaction_session_timeout = %L', p_role, '60s');
    EXECUTE format('ALTER ROLE %I SET lock_timeout = %L', p_role, '5s');
    INSERT INTO runner_logins (role_name, tenant_id, account_id) VALUES (p_role, p_tenant_id, p_account_id);
    RETURN p_role;
END
$$;

REVOKE ALL ON FUNCTION cb_fixture_account(text, text, name, text, text, text, bytea, boolean) FROM PUBLIC;
