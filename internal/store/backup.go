package store

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// A backup is a gzipped tar with, in this order:
//
//	manifest.json               what the archive holds and which schema it fits
//	tables/<table>/<chunk>.copy the table's rows in COPY text format, split into
//	                            chunks that are concatenated in order
//	complete.json               the row count of every table
//
// Only data is stored. The schema is the migrations in the binary, so a backup
// is restored by the version that wrote it, which then upgrades as usual. It is
// written here rather than by pg_dump because the indexer ships as one static
// binary in an image without Postgres tools.
const (
	backupFormat        = 1
	backupManifestName  = "manifest.json"
	backupCompleteName  = "complete.json"
	backupTablePrefix   = "tables/"
	backupChunkSize     = 4 << 20
	backupMaxHeaderSize = 1 << 20
)

// backupLockKey is the advisory lock that keeps two backups, or a backup and a
// restore, from running at once. It must differ from the other lock keys.
const backupLockKey = int64(0x706c696d2d62616b) // "plim-bak" in hex ASCII

var (
	// ErrBackupRunning means another backup or restore holds the lock.
	ErrBackupRunning = errors.New("another backup or restore is running")
	// ErrNotEmpty means a restore would overwrite rows and was not forced to.
	ErrNotEmpty = errors.New("database is not empty")
)

// BackupInfo identifies a backup.
type BackupInfo struct {
	// Version is the indexer version that wrote it.
	Version   string    `json:"indexer_version"`
	CreatedAt time.Time `json:"created_at"`
}

// BackupSummary is what a backup or a restore moved.
type BackupSummary struct {
	BackupInfo
	// Rows is the number of rows per table.
	Rows map[string]int64
}

// TotalRows is the number of rows across every table.
func (b BackupSummary) TotalRows() int64 {
	var n int64
	for _, rows := range b.Rows {
		n += rows
	}
	return n
}

type backupManifest struct {
	Format int `json:"format"`
	BackupInfo
	Migrations []string      `json:"migrations"`
	Tables     []backupTable `json:"tables"`
}

type backupTable struct {
	Name    string   `json:"name"`
	Columns []string `json:"columns"`
}

// columnList is the table's columns quoted for SQL.
func (t backupTable) columnList() string {
	quoted := make([]string, len(t.Columns))
	for i, c := range t.Columns {
		quoted[i] = pgx.Identifier{c}.Sanitize()
	}
	return strings.Join(quoted, ", ")
}

func (t backupTable) quoted() string { return pgx.Identifier{t.Name}.Sanitize() }

type backupComplete struct {
	Rows map[string]int64 `json:"rows"`
}

// WriteBackup writes every table to w as of one moment. Reads and ingestion
// carry on meanwhile. An archive is only whole when WriteBackup returned nil.
func (s *Store) WriteBackup(ctx context.Context, w io.Writer, info BackupInfo) (BackupSummary, error) {
	defer measureQuery("backup")()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return BackupSummary{}, fmt.Errorf("begin backup: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if err := lockBackup(ctx, tx); err != nil {
		return BackupSummary{}, err
	}
	manifest := backupManifest{Format: backupFormat, BackupInfo: info}
	if manifest.Migrations, err = appliedMigrationNames(ctx, tx); err != nil {
		return BackupSummary{}, err
	}
	if manifest.Tables, err = backupTables(ctx, tx); err != nil {
		return BackupSummary{}, err
	}

	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	if err := writeBackupJSON(tw, backupManifestName, info.CreatedAt, manifest); err != nil {
		return BackupSummary{}, err
	}
	summary := BackupSummary{BackupInfo: info, Rows: make(map[string]int64, len(manifest.Tables))}
	for _, t := range manifest.Tables {
		chunks := &chunkWriter{tw: tw, table: t.Name, modTime: info.CreatedAt}
		// COPY of a query, because COPY of a partitioned table is refused.
		tag, err := tx.Conn().PgConn().CopyTo(ctx, chunks,
			`COPY (SELECT `+t.columnList()+` FROM `+t.quoted()+`) TO STDOUT`)
		if err != nil {
			return BackupSummary{}, fmt.Errorf("back up %s: %w", t.Name, err)
		}
		if err := chunks.flush(); err != nil {
			return BackupSummary{}, fmt.Errorf("back up %s: %w", t.Name, err)
		}
		summary.Rows[t.Name] = tag.RowsAffected()
	}
	if err := writeBackupJSON(tw, backupCompleteName, info.CreatedAt, backupComplete{Rows: summary.Rows}); err != nil {
		return BackupSummary{}, err
	}
	if err := tw.Close(); err != nil {
		return BackupSummary{}, fmt.Errorf("finish backup: %w", err)
	}
	if err := gz.Close(); err != nil {
		return BackupSummary{}, fmt.Errorf("finish backup: %w", err)
	}
	return summary, nil
}

// RestoreBackup replaces the contents of every table with the backup read from
// r, in one transaction: on any error the database is left as it was. It
// refuses a backup of another schema version, a truncated one, and, unless
// force is set, a database that already holds rows.
func (s *Store) RestoreBackup(ctx context.Context, r io.Reader, force bool) (BackupSummary, error) {
	defer measureQuery("restore")()
	gz, err := gzip.NewReader(r)
	if err != nil {
		return BackupSummary{}, fmt.Errorf("read backup: %w", err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var manifest backupManifest
	if _, err := tr.Next(); err != nil {
		return BackupSummary{}, fmt.Errorf("read backup manifest: %w", err)
	}
	if err := readBackupJSON(tr, &manifest); err != nil {
		return BackupSummary{}, fmt.Errorf("read backup manifest: %w", err)
	}
	if manifest.Format != backupFormat {
		return BackupSummary{}, fmt.Errorf("backup has format %d, this version reads format %d", manifest.Format, backupFormat)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return BackupSummary{}, fmt.Errorf("begin restore: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := lockBackup(ctx, tx); err != nil {
		return BackupSummary{}, err
	}
	if err := checkBackupSchema(ctx, tx, manifest); err != nil {
		return BackupSummary{}, err
	}
	if err := clearForRestore(ctx, tx, manifest.Tables, force); err != nil {
		return BackupSummary{}, err
	}

	tables := make(map[string]backupTable, len(manifest.Tables))
	restored := make(map[string]int64, len(manifest.Tables))
	for _, t := range manifest.Tables {
		tables[t.Name] = t
		restored[t.Name] = 0
	}
	entries := &backupEntries{tr: tr}
	for {
		name, err := entries.next()
		if err != nil {
			return BackupSummary{}, fmt.Errorf("backup is truncated or damaged: %w", err)
		}
		if name == backupCompleteName {
			break
		}
		t, ok := tables[tableOfEntry(name)]
		if !ok {
			return BackupSummary{}, fmt.Errorf("backup holds an unexpected entry %q", name)
		}
		tag, err := tx.Conn().PgConn().CopyFrom(ctx, entries.table(t.Name),
			`COPY `+t.quoted()+` (`+t.columnList()+`) FROM STDIN`)
		if err != nil {
			return BackupSummary{}, fmt.Errorf("restore %s: %w", t.Name, err)
		}
		restored[t.Name] += tag.RowsAffected()
	}
	var complete backupComplete
	if err := readBackupJSON(tr, &complete); err != nil {
		return BackupSummary{}, fmt.Errorf("read backup row counts: %w", err)
	}
	if !maps.Equal(complete.Rows, restored) {
		return BackupSummary{}, fmt.Errorf("backup is damaged: it records rows %v but holds %v", complete.Rows, restored)
	}
	// Reading to the end is what makes gzip verify its checksum.
	trailing, err := io.Copy(io.Discard, io.LimitReader(gz, backupMaxHeaderSize))
	if err != nil {
		return BackupSummary{}, fmt.Errorf("backup is truncated or damaged: %w", err)
	}
	if trailing == backupMaxHeaderSize {
		return BackupSummary{}, errors.New("backup has data after its last entry")
	}

	if err := resetSequences(ctx, tx); err != nil {
		return BackupSummary{}, err
	}
	if err := refreshLatestCoverage(ctx, tx); err != nil {
		return BackupSummary{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return BackupSummary{}, fmt.Errorf("commit restore: %w", err)
	}
	return BackupSummary{BackupInfo: manifest.BackupInfo, Rows: restored}, nil
}

// lockBackup takes the backup lock until tx ends.
func lockBackup(ctx context.Context, tx pgx.Tx) error {
	var locked bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, backupLockKey).Scan(&locked); err != nil {
		return fmt.Errorf("lock backups: %w", err)
	}
	if !locked {
		return ErrBackupRunning
	}
	return nil
}

// appliedMigrationNames lists the database's migrations by name. A row written by
// an old version can name several, joined by commas (see migrate).
func appliedMigrationNames(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT name FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	recorded, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	var names []string
	for _, r := range recorded {
		names = append(names, strings.Split(r, ",")...)
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// backupTables lists the tables that hold data, each after the tables its
// foreign keys refer to, so a restore can load them in order. Partitions are
// covered by their parent, and schema_migrations belongs to the schema.
func backupTables(ctx context.Context, tx pgx.Tx) ([]backupTable, error) {
	rows, err := tx.Query(ctx, `
		SELECT c.relname::text,
		       array_agg(a.attname::text ORDER BY a.attnum),
		       ARRAY(SELECT DISTINCT f.confrelid::regclass::text FROM pg_constraint f
		             WHERE f.conrelid = c.oid AND f.contype = 'f' AND f.confrelid <> c.oid)
		FROM pg_class c
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0
		                   AND NOT a.attisdropped AND a.attgenerated = ''
		WHERE c.relnamespace = current_schema()::regnamespace
		  AND c.relkind IN ('r', 'p') AND NOT c.relispartition
		  AND c.relname <> 'schema_migrations'
		GROUP BY c.oid, c.relname
		ORDER BY c.relname`)
	if err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}
	defer rows.Close()
	var pending []backupTable
	refs := map[string][]string{}
	for rows.Next() {
		var t backupTable
		var references []string
		if err := rows.Scan(&t.Name, &t.Columns, &references); err != nil {
			return nil, fmt.Errorf("list tables: %w", err)
		}
		pending = append(pending, t)
		refs[t.Name] = references
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list tables: %w", err)
	}

	var ordered []backupTable
	placed := map[string]bool{}
	for len(pending) > 0 {
		var blocked []backupTable
		for _, t := range pending {
			if slices.ContainsFunc(refs[t.Name], func(ref string) bool { return !placed[ref] }) {
				blocked = append(blocked, t)
				continue
			}
			ordered = append(ordered, t)
			placed[t.Name] = true
		}
		if len(blocked) == len(pending) {
			return nil, fmt.Errorf("foreign keys of %s form a cycle", blocked[0].Name)
		}
		pending = blocked
	}
	return ordered, nil
}

// checkBackupSchema refuses a backup whose schema is not exactly this one.
func checkBackupSchema(ctx context.Context, tx pgx.Tx, m backupManifest) error {
	migrations, err := appliedMigrationNames(ctx, tx)
	if err != nil {
		return err
	}
	if !slices.Equal(migrations, m.Migrations) {
		return fmt.Errorf("backup was written by indexer version %q with other schema migrations (only in the backup: %v, only in this database: %v); restore it with that version, then upgrade",
			m.Version, missingFrom(migrations, m.Migrations), missingFrom(m.Migrations, migrations))
	}
	tables, err := backupTables(ctx, tx)
	if err != nil {
		return err
	}
	if !slices.EqualFunc(tables, m.Tables, func(a, b backupTable) bool {
		return a.Name == b.Name && slices.Equal(a.Columns, b.Columns)
	}) {
		return errors.New("backup holds other tables or columns than this database")
	}
	return nil
}

// missingFrom returns the names in want that have does not hold.
func missingFrom(have, want []string) []string {
	var out []string
	for _, name := range want {
		if !slices.Contains(have, name) {
			out = append(out, name)
		}
	}
	return out
}

// clearForRestore empties the tables, refusing to delete rows without force.
func clearForRestore(ctx context.Context, tx pgx.Tx, tables []backupTable, force bool) error {
	names := make([]string, len(tables))
	for i, t := range tables {
		names[i] = t.quoted()
		if force {
			continue
		}
		var occupied bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM `+t.quoted()+`)`).Scan(&occupied); err != nil {
			return fmt.Errorf("check that %s is empty: %w", t.Name, err)
		}
		if occupied {
			return fmt.Errorf("%w: %s has rows", ErrNotEmpty, t.Name)
		}
	}
	if _, err := tx.Exec(ctx, `TRUNCATE `+strings.Join(names, ", ")+` RESTART IDENTITY`); err != nil {
		return fmt.Errorf("empty tables: %w", err)
	}
	return nil
}

// resetSequences moves every serial column's sequence past the restored ids.
func resetSequences(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, `
		SELECT c.relname::text, a.attname::text, pg_get_serial_sequence(quote_ident(c.relname), a.attname)
		FROM pg_class c JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
		WHERE c.relnamespace = current_schema()::regnamespace AND c.relkind IN ('r', 'p')
		  AND pg_get_serial_sequence(quote_ident(c.relname), a.attname) IS NOT NULL`)
	if err != nil {
		return fmt.Errorf("list sequences: %w", err)
	}
	type serial struct{ Table, Column, Sequence string }
	serials, err := pgx.CollectRows(rows, pgx.RowToStructByPos[serial])
	if err != nil {
		return fmt.Errorf("list sequences: %w", err)
	}
	for _, s := range serials {
		column := pgx.Identifier{s.Column}.Sanitize()
		if _, err := tx.Exec(ctx, `SELECT setval($1::text::regclass, max(`+column+`)) FROM `+
			pgx.Identifier{s.Table}.Sanitize()+` HAVING max(`+column+`) IS NOT NULL`, s.Sequence); err != nil {
			return fmt.Errorf("reset sequence %s: %w", s.Sequence, err)
		}
	}
	return nil
}

func writeBackupJSON(tw *tar.Writer, name string, modTime time.Time, v any) error {
	body, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("encode %s: %w", name, err)
	}
	return writeBackupEntry(tw, name, modTime, body)
}

func writeBackupEntry(tw *tar.Writer, name string, modTime time.Time, body []byte) error {
	if err := tw.WriteHeader(&tar.Header{
		Name: name, Mode: 0o600, Size: int64(len(body)), ModTime: modTime,
	}); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	if _, err := tw.Write(body); err != nil {
		return fmt.Errorf("write %s: %w", name, err)
	}
	return nil
}

// readBackupJSON decodes the current tar entry.
func readBackupJSON(tr *tar.Reader, v any) error {
	return json.NewDecoder(io.LimitReader(tr, backupMaxHeaderSize)).Decode(v)
}

// chunkWriter splits a table's rows into tar entries. A tar entry needs its
// size up front, which a table being copied does not have.
type chunkWriter struct {
	tw      *tar.Writer
	table   string
	modTime time.Time
	buf     []byte
	chunks  int
}

func (c *chunkWriter) Write(p []byte) (int, error) {
	c.buf = append(c.buf, p...)
	if len(c.buf) >= backupChunkSize {
		if err := c.flush(); err != nil {
			return 0, err
		}
	}
	return len(p), nil
}

func (c *chunkWriter) flush() error {
	if len(c.buf) == 0 {
		return nil
	}
	c.chunks++
	name := fmt.Sprintf("%s%s/%06d.copy", backupTablePrefix, c.table, c.chunks)
	if err := writeBackupEntry(c.tw, name, c.modTime, c.buf); err != nil {
		return err
	}
	c.buf = c.buf[:0]
	return nil
}

// tableOfEntry is the table a chunk belongs to, empty for any other entry.
func tableOfEntry(name string) string {
	rest, ok := strings.CutPrefix(name, backupTablePrefix)
	if !ok {
		return ""
	}
	table, _, _ := strings.Cut(rest, "/")
	return table
}

// backupEntries walks the archive's entries, joining the chunks of a table.
type backupEntries struct {
	tr *tar.Reader
	// peeked is an entry read past the end of a table and not yet returned.
	peeked string
}

func (e *backupEntries) next() (string, error) {
	if name := e.peeked; name != "" {
		e.peeked = ""
		return name, nil
	}
	h, err := e.tr.Next()
	if err != nil {
		return "", err
	}
	return h.Name, nil
}

// table reads the current entry and the chunks of the same table after it.
func (e *backupEntries) table(name string) io.Reader { return &tableReader{entries: e, table: name} }

type tableReader struct {
	entries *backupEntries
	table   string
	done    bool
}

func (r *tableReader) Read(p []byte) (int, error) {
	for !r.done {
		n, err := r.entries.tr.Read(p)
		if n > 0 || !errors.Is(err, io.EOF) {
			if errors.Is(err, io.EOF) {
				err = nil // The next call moves on to the next chunk.
			}
			return n, err
		}
		h, err := r.entries.tr.Next()
		if err != nil {
			// The archive never ends with a table, so this is a truncation and
			// must not look like the end of the rows.
			return 0, fmt.Errorf("archive ends inside %s: %w", r.table, errors.Join(err, io.ErrUnexpectedEOF))
		}
		if tableOfEntry(h.Name) != r.table {
			r.entries.peeked = h.Name
			r.done = true
		}
	}
	return 0, io.EOF
}
