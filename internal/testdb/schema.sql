CREATE ROLE cb_runner NOLOGIN NOBYPASSRLS;

CREATE FUNCTION app_tenant_id() RETURNS text
LANGUAGE sql STABLE
AS $$ SELECT nullif(current_setting('app.tenant_id', true), '') $$;

CREATE FUNCTION app_account_id() RETURNS text
LANGUAGE sql STABLE
AS $$ SELECT nullif(current_setting('app.account_id', true), '') $$;

CREATE TABLE accounts (
    id text PRIMARY KEY CHECK (id ~ '^acc_[0-9a-f]{16}$'),
    tenant_id text NOT NULL,
    channel text NOT NULL,
    expected_number text NOT NULL,
    wrapped_key bytea NOT NULL,
    sandbox boolean NOT NULL DEFAULT false,
    UNIQUE (tenant_id, id)
);

CREATE TABLE inbox (
    tenant_id text NOT NULL,
    account_id text NOT NULL,
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    received_at timestamptz NOT NULL DEFAULT now(),
    payload bytea NOT NULL CHECK (length(payload) >= 33),
    attempts int NOT NULL DEFAULT 0,
    quarantined boolean NOT NULL DEFAULT false,
    FOREIGN KEY (tenant_id, account_id) REFERENCES accounts (tenant_id, id) ON DELETE CASCADE
);

CREATE INDEX inbox_pending ON inbox (account_id) WHERE NOT quarantined;

CREATE FUNCTION inbox_cap() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
BEGIN
    IF (SELECT count(*) FROM inbox WHERE account_id = NEW.account_id AND NOT quarantined) >= 5000 THEN
        RAISE EXCEPTION 'inbox backlog is at its cap' USING ERRCODE = '53400';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER inbox_cap BEFORE INSERT ON inbox FOR EACH ROW EXECUTE FUNCTION inbox_cap();

CREATE FUNCTION inbox_backlog(account_id text) RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, public
AS $$
    SELECT count(*) FROM inbox i
    WHERE i.tenant_id = app_tenant_id()
      AND i.account_id = $1
      AND (app_account_id() IS NULL OR i.account_id = app_account_id())
      AND NOT i.quarantined
$$;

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

ALTER TABLE accounts ENABLE ROW LEVEL SECURITY;
ALTER TABLE inbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE device_store ENABLE ROW LEVEL SECURITY;

CREATE POLICY runner_own_account ON accounts TO cb_runner
    USING (tenant_id = app_tenant_id() AND id = app_account_id())
    WITH CHECK (tenant_id = app_tenant_id() AND id = app_account_id());

CREATE POLICY runner_own_inbox ON inbox TO cb_runner
    USING (tenant_id = app_tenant_id() AND account_id = app_account_id())
    WITH CHECK (tenant_id = app_tenant_id() AND account_id = app_account_id());

CREATE POLICY runner_own_device_store ON device_store TO cb_runner
    USING (tenant_id = app_tenant_id() AND account_id = app_account_id())
    WITH CHECK (tenant_id = app_tenant_id() AND account_id = app_account_id());

REVOKE ALL ON FUNCTION inbox_cap() FROM PUBLIC;
REVOKE ALL ON FUNCTION inbox_backlog(text) FROM PUBLIC;

GRANT USAGE ON SCHEMA public TO cb_runner;
GRANT SELECT (id, tenant_id, channel, expected_number, wrapped_key, sandbox) ON accounts TO cb_runner;
GRANT INSERT (tenant_id, account_id, payload) ON inbox TO cb_runner;
GRANT SELECT, INSERT, UPDATE, DELETE ON device_store TO cb_runner;
GRANT EXECUTE ON FUNCTION inbox_backlog(text) TO cb_runner;
