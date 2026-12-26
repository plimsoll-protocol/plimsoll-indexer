package store

import (
	"context"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// catalogOf describes everything a migration can create in the public schema,
// materialised views and sequences included, one line each.
func catalogOf(t *testing.T, p *pgxpool.Pool) []string {
	t.Helper()
	var out []string
	for _, q := range []string{
		`SELECT 'relation ' || relkind::text || ' ' || relname FROM pg_class WHERE relnamespace = 'public'::regnamespace`,
		`SELECT 'column ' || c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
		        || ' notnull=' || a.attnotnull || ' default=' || COALESCE(pg_get_expr(d.adbin, d.adrelid), '-')
		 FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid
		 LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
		 WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p', 'm', 'v')
		   AND a.attnum > 0 AND NOT a.attisdropped`,
		`SELECT 'index ' || indexdef FROM pg_indexes WHERE schemaname = 'public'`,
		`SELECT 'constraint ' || conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid)
		 FROM pg_constraint WHERE connamespace = 'public'::regnamespace`,
		`SELECT 'view ' || matviewname || ' ' || definition FROM pg_matviews WHERE schemaname = 'public'`,
		`SELECT 'routine ' || oid::regprocedure FROM pg_proc WHERE pronamespace = 'public'::regnamespace`,
		`SELECT 'trigger ' || pg_get_triggerdef(t.oid) FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
		 WHERE c.relnamespace = 'public'::regnamespace AND NOT t.tgisinternal`,
	} {
		rows, err := p.Query(context.Background(), q+` ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, lines...)
	}
	return out
}

// contentsOf is every row of every table, schema_migrations included.
func contentsOf(t *testing.T, p *pgxpool.Pool) []string {
	t.Helper()
	ctx := context.Background()
	rows, err := p.Query(ctx, `SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, table := range tables {
		rows, err := p.Query(ctx, `SELECT to_jsonb(t)::text FROM `+pgx.Identifier{table}.Sanitize()+` t ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range lines {
			out = append(out, table+" "+l)
		}
	}
	return out
}

// rollbackSeed puts rows in the tables of 0001 that later migrations rewrite,
// so a rollback has changed data to restore as well as schema.
const rollbackSeed = `
INSERT INTO assets (sac, code, issuer, listed_ledger, listed_at, event_id)
VALUES ('CSAC', 'PUSD', 'GISS', 7, '2026-01-01Z', 'ev-1');
INSERT INTO breakdowns (hash, sac, body) VALUES ('h1', 'CSAC', '{}');
INSERT INTO supply_snapshots (event_id, sac, amount, at_ledger, breakdown_hash, poster, posted_ledger, posted_at, tx_hash)
VALUES ('ev-2', 'CSAC', 5, 7, 'h1', 'GPOSTER', 8, '2026-01-01Z', 'tx-2');
INSERT INTO reserve_reports (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash)
VALUES ('ev-3', 'CSAC', 2, 9, '2026-01-01Z', 'GREP', 'd', 'https://example.com', 9, '2026-01-01Z', 'tx-3');
INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at)
VALUES ('GREP', 2, 'Acme', true, 7, '2026-01-01Z'), ('GGONE', 2, 'Gone', false, 7, '2026-01-01Z');
INSERT INTO ingest_cursor (name, cursor, ledger) VALUES ('plimsoll-events', 'c', 9);`

// requireRollback runs m after the files already in applied, makes it fail at
// the very end, and checks that nothing it did is left.
func requireRollback(t *testing.T, p *pgxpool.Pool, applied fstest.MapFS, m migration, body []byte) {
	t.Helper()
	schema, data := catalogOf(t, p), contentsOf(t, p)
	applied[m.key()+".sql"] = &fstest.MapFile{Data: []byte(string(body) + "\n;SELECT 1/0;")}
	err := migrate(context.Background(), p, applied)
	if err == nil || !strings.Contains(err.Error(), "apply migration "+m.key()) ||
		!strings.Contains(err.Error(), "division by zero") {
		t.Fatalf("err = %v, want the failure placed after the migration", err)
	}
	if d := schemaDiff(catalogOf(t, p), schema); len(d) > 0 {
		t.Errorf("schema left behind:\n%s", strings.Join(d, "\n"))
	}
	if d := schemaDiff(contentsOf(t, p), data); len(d) > 0 {
		t.Errorf("rows not restored:\n%s", strings.Join(d, "\n"))
	}
}

// repairMigration only acts on databases older than the event_id keys in 0001.
// TestRepairMigrationRollsBack gives it one.
const repairMigration = "0004_event_idempotency"

// Migrations have no down files: what protects a database from a bad release is
// that a migration which fails leaves nothing behind. This proves it for each
// embedded migration. With the ones before it applied and rows in place, the
// migration runs in full and then fails; the schema and every row must be as
// they were, and the real migration must then apply. A new migration is covered
// by being added to the directory.
func TestEveryMigrationRollsBack(t *testing.T) {
	ctx := context.Background()
	p := testPool(t, newDatabase(t))
	all, err := loadMigrations(migrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	applied := fstest.MapFS{}
	for i, m := range all {
		ok := t.Run(m.key(), func(t *testing.T) {
			file := m.key() + ".sql"
			body, err := fs.ReadFile(migrationsFS(), file)
			if err != nil {
				t.Fatal(err)
			}
			schema := catalogOf(t, p)
			requireRollback(t, p, applied, m, body)

			applied[file] = &fstest.MapFile{Data: body}
			if err := migrate(ctx, p, applied); err != nil {
				t.Fatalf("apply after the rollback: %v", err)
			}
			// Otherwise the comparison above had nothing to catch.
			if m.key() != repairMigration && slices.Equal(catalogOf(t, p), schema) {
				t.Error("the migration changes nothing this test can see")
			}
			if i == 0 {
				if _, err := p.Exec(ctx, rollbackSeed); err != nil {
					t.Fatalf("seed: %v", err)
				}
			}
		})
		if !ok {
			t.Fatalf("stopped at %s", m.key())
		}
	}

	// Failing and retrying every migration ends where a clean upgrade does. It
	// upgrades the same rows: 0017 creates a partition for each month they span.
	clean := testPool(t, newDatabase(t))
	if err := migrate(ctx, clean, migrationsUpTo(t, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := clean.Exec(ctx, rollbackSeed); err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, clean, migrationsFS()); err != nil {
		t.Fatal(err)
	}
	if d := schemaDiff(catalogOf(t, p), catalogOf(t, clean)); len(d) > 0 {
		t.Errorf("schema differs from a clean upgrade:\n%s", strings.Join(d, "\n"))
	}
}

// An upgrade runs every pending migration in one transaction, so whichever one
// fails, the database stays at the release it came from.
func TestUpgradeFailingAtAnyMigrationRestoresTheOldRelease(t *testing.T) {
	ctx := context.Background()
	p := testPool(t, newDatabase(t))
	all, err := loadMigrations(migrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	if err := migrate(ctx, p, migrationsUpTo(t, 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, rollbackSeed); err != nil {
		t.Fatal(err)
	}
	schema, data := catalogOf(t, p), contentsOf(t, p)
	for _, m := range all[1:] {
		files := migrationsUpTo(t, all[len(all)-1].Version)
		file := m.key() + ".sql"
		files[file] = &fstest.MapFile{Data: []byte(fmt.Sprintf("%s\n;SELECT 1/0;", files[file].Data))}
		if err := migrate(ctx, p, files); err == nil || !strings.Contains(err.Error(), "apply migration "+m.key()) {
			t.Fatalf("%s: err = %v", m.key(), err)
		}
		if d := append(schemaDiff(catalogOf(t, p), schema), schemaDiff(contentsOf(t, p), data)...); len(d) > 0 {
			t.Fatalf("failing at %s left:\n%s", m.key(), strings.Join(d, "\n"))
		}
	}
}

// On a database without the event_id keys and with an event stored twice,
// 0004 deletes a row and adds two constraints; all of it must be undone.
func TestRepairMigrationRollsBack(t *testing.T) {
	ctx := context.Background()
	p := testPool(t, newDatabase(t))
	applied := migrationsUpTo(t, 3)
	if err := migrate(ctx, p, applied); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Exec(ctx, rollbackSeed+`
		ALTER TABLE supply_snapshots DROP CONSTRAINT supply_snapshots_pkey;
		ALTER TABLE reserve_reports DROP CONSTRAINT reserve_reports_pkey;
		INSERT INTO supply_snapshots SELECT * FROM supply_snapshots;`); err != nil {
		t.Fatal(err)
	}
	all, err := loadMigrations(migrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	i := slices.IndexFunc(all, func(m migration) bool { return m.key() == repairMigration })
	body, err := fs.ReadFile(migrationsFS(), repairMigration+".sql")
	if err != nil {
		t.Fatal(err)
	}
	requireRollback(t, p, applied, all[i], body)

	applied[repairMigration+".sql"] = &fstest.MapFile{Data: body}
	if err := migrate(ctx, p, applied); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := p.QueryRow(ctx, `SELECT count(*) FROM supply_snapshots`).Scan(&rows); err != nil || rows != 1 {
		t.Errorf("%d rows after the repair, want 1 (%v)", rows, err)
	}
	if err := p.QueryRow(ctx, `SELECT count(*) FROM pg_constraint WHERE conname LIKE '%_event_id_unique'`).Scan(&rows); err != nil || rows != 2 {
		t.Errorf("%d event_id constraints after the repair, want 2 (%v)", rows, err)
	}
}
