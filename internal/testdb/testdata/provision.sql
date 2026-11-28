-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION cb_runner_login_provision(p_account_id text, p_password text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, public, pg_temp
AS $$
DECLARE
    v_tenant text;
    v_role name := 'cbm_' || substr(p_account_id, 5);
BEGIN
    SELECT tenant_id INTO STRICT v_tenant FROM accounts WHERE id = p_account_id;
    EXECUTE format('CREATE ROLE %I LOGIN NOBYPASSRLS CONNECTION LIMIT 4 PASSWORD %L IN ROLE cb_runner', v_role, p_password);
    INSERT INTO runner_logins (role_name, tenant_id, account_id) VALUES (v_role, v_tenant, p_account_id);
END
$$;
-- +goose StatementEnd

-- +goose Down
DROP FUNCTION cb_runner_login_provision(text, text);
