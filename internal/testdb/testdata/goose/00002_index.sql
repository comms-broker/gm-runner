-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY widgets_note ON widgets (note);

-- +goose Down
DROP INDEX widgets_note;
