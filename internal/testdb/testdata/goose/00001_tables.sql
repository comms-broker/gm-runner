-- +goose Up
-- a leading comment
CREATE TABLE widgets (
    id bigint PRIMARY KEY, -- trailing comment;
    note text DEFAULT 'a;b'
);

-- +goose StatementBegin
CREATE FUNCTION widget_count() RETURNS bigint
LANGUAGE plpgsql AS $$
BEGIN
    RETURN (SELECT count(*) FROM widgets);
END
$$;
-- +goose StatementEnd

INSERT INTO widgets (id) VALUES (1); -- one

-- +goose Down
DROP FUNCTION widget_count();
DROP TABLE widgets;
