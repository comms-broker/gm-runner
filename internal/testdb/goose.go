package testdb

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
)

type migration struct {
	name          string
	statements    []string
	noTransaction bool
}

func parseGoose(name, src string) (migration, error) {
	m := migration{name: name}
	var (
		inUp, sawUp, inBlock bool
		buf                  strings.Builder
	)
	flush := func() {
		if s := strings.TrimSpace(buf.String()); s != "" {
			m.statements = append(m.statements, s)
		}
		buf.Reset()
	}
	sc := bufio.NewScanner(strings.NewReader(src))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		line := sc.Text()
		trimmed := strings.TrimSpace(line)
		if after, ok := strings.CutPrefix(trimmed, "-- +goose"); ok {
			switch strings.ToUpper(strings.TrimSpace(after)) {
			case "UP":
				if sawUp {
					return m, fmt.Errorf("%s: more than one Up annotation", name)
				}
				inUp, sawUp = true, true
			case "DOWN":
				if inBlock {
					return m, fmt.Errorf("%s: Down inside a statement block", name)
				}
				flush()
				inUp = false
			case "STATEMENTBEGIN":
				if inUp {
					flush()
				}
				inBlock = true
			case "STATEMENTEND":
				if !inBlock {
					return m, fmt.Errorf("%s: StatementEnd without StatementBegin", name)
				}
				inBlock = false
				if inUp {
					flush()
				}
			case "NO TRANSACTION":
				m.noTransaction = true
			default:
				return m, fmt.Errorf("%s: unsupported goose annotation %q", name, strings.TrimSpace(after))
			}
			continue
		}
		if !inUp {
			continue
		}
		if !inBlock && (trimmed == "" || strings.HasPrefix(trimmed, "--")) && strings.TrimSpace(buf.String()) == "" {
			continue
		}
		buf.WriteString(line)
		buf.WriteByte('\n')
		if !inBlock && endsWithSemicolon(line) {
			flush()
		}
	}
	if err := sc.Err(); err != nil {
		return m, fmt.Errorf("%s: %w", name, err)
	}
	if !sawUp {
		return m, fmt.Errorf("%s: no Up annotation", name)
	}
	if inBlock {
		return m, fmt.Errorf("%s: StatementBegin without StatementEnd", name)
	}
	if strings.TrimSpace(buf.String()) != "" {
		return m, fmt.Errorf("%s: statement without a terminating semicolon", name)
	}
	return m, nil
}

func endsWithSemicolon(line string) bool {
	last := ""
	for _, word := range strings.Fields(line) {
		if strings.HasPrefix(word, "--") {
			break
		}
		last = word
	}
	return strings.HasSuffix(last, ";")
}

func loadMigrations(dir string) ([]migration, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return nil, errors.New("no .sql migrations found")
	}
	sort.Strings(names)
	out := make([]migration, 0, len(names))
	for _, n := range names {
		src, err := os.ReadFile(filepath.Join(dir, n)) //nolint:gosec // test helper reads a directory the developer names
		if err != nil {
			return nil, err
		}
		m, err := parseGoose(n, string(src))
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, nil
}

func applyMigrations(ctx context.Context, conn *pgx.Conn, migrations []migration) error {
	for _, m := range migrations {
		if err := applyMigration(ctx, conn, m); err != nil {
			return fmt.Errorf("migration %s: %w", m.name, err)
		}
	}
	return nil
}

func applyMigration(ctx context.Context, conn *pgx.Conn, m migration) error {
	if m.noTransaction {
		for _, s := range m.statements {
			if _, err := conn.PgConn().Exec(ctx, s).ReadAll(); err != nil {
				return err
			}
		}
		return nil
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	for _, s := range m.statements {
		if _, err := tx.Conn().PgConn().Exec(ctx, s).ReadAll(); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
