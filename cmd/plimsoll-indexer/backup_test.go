package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jackc/pgx/v5"
)

// objectStore answers the S3 requests a backup smaller than one part makes.
type objectStore struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func (o *objectStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/bucket/")
	switch {
	case r.URL.Query().Has("list-type"):
		var keys []string
		for k := range o.objects {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		fmt.Fprint(w, `<ListBucketResult>`)
		for _, k := range keys {
			fmt.Fprintf(w, `<Contents><Key>%s</Key><Size>%d</Size></Contents>`, k, len(o.objects[k]))
		}
		fmt.Fprint(w, `</ListBucketResult>`)
	case r.Method == http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		o.objects[key] = body
	case r.Method == http.MethodGet:
		_, _ = w.Write(o.objects[key])
	default:
		http.Error(w, "unexpected request", http.StatusNotImplemented)
	}
}

// startPostgres runs an embedded Postgres for one test and returns a function
// that makes a URL from a database name.
func startPostgres(t *testing.T) func(database string) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := uint32(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	dir := t.TempDir()
	var serverLog bytes.Buffer
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.V16).
		Port(port).
		RuntimePath(filepath.Join(dir, "runtime")).
		DataPath(filepath.Join(dir, "data")).
		BinariesPath(filepath.Join(dir, "bin")).
		StartTimeout(60 * time.Second).
		Logger(&serverLog))
	if err := pg.Start(); err != nil {
		t.Fatalf("embedded postgres: %v\n%s", err, serverLog.String())
	}
	t.Cleanup(func() {
		if err := pg.Stop(); err != nil {
			t.Errorf("embedded postgres stop: %v", err)
		}
	})
	return func(database string) string {
		return fmt.Sprintf("postgres://postgres:postgres@localhost:%d/%s?sslmode=disable", port, database)
	}
}

// The two commands an operator relies on after losing a database, from the
// environment to the rows.
func TestBackupAndRestoreCommands(t *testing.T) {
	if testing.Short() {
		t.Skip("needs embedded postgres")
	}
	ctx := context.Background()
	url := startPostgres(t)
	admin, err := pgx.Connect(ctx, url("postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	for _, name := range []string{"source", "target"} {
		if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
			t.Fatal(err)
		}
	}
	bucket := &objectStore{objects: map[string][]byte{}}
	srv := httptest.NewServer(bucket)
	defer srv.Close()
	for k, v := range map[string]string{
		"GO_ENV":                      "production",
		"DATABASE_URL":                url("source"),
		"COVERAGE_LEDGER_ID":          "CC2QQ7R4FLPHZP7KA5AO4IASXXICTG6N4GQXCXITTEBNYQEYTYXKMN4D",
		"REPORTER_REGISTRY_ID":        "CCZCBR7MGSW5LGIEUQR5TU5Z7JQWBDEESB3RGPTRPMCBUMOISRPY7GOB",
		"BACKUP_S3_BUCKET":            "bucket",
		"BACKUP_S3_ENDPOINT":          srv.URL,
		"BACKUP_S3_PREFIX":            "testnet/",
		"BACKUP_S3_PATH_STYLE":        "true",
		"BACKUP_S3_ACCESS_KEY_ID":     "id",
		"BACKUP_S3_SECRET_ACCESS_KEY": "secret",
	} {
		t.Setenv(k, v)
	}
	var stdout, stderr bytes.Buffer
	run := func(command func([]string, io.Writer, io.Writer) int, args ...string) int {
		stdout.Reset()
		stderr.Reset()
		return command(args, &stdout, &stderr)
	}

	if code := run(runRestoreCommand); code != 1 || !strings.Contains(stderr.String(), "no backups") {
		t.Fatalf("restore from an empty bucket: exit %d, %s", code, stderr.String())
	}
	if code := runMigrateCommand(nil, &stdout, &stderr); code != 0 {
		t.Fatalf("migrate: exit %d", code)
	}
	source, err := pgx.Connect(ctx, url("source"))
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close(ctx)
	if _, err := source.Exec(ctx, `
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash)
		VALUES ('e1', 'CSAC', 1, 10, '2025-03-01Z', 'G', 'h', 'u', 1, '2025-03-01Z', 't')`); err != nil {
		t.Fatal(err)
	}
	if code := run(runBackupCommand); code != 0 || len(bucket.objects) != 1 {
		t.Fatalf("backup: exit %d, %d objects, %s", code, len(bucket.objects), stderr.String())
	}
	if code := run(runBackupCommand, "-list"); code != 0 || !strings.HasPrefix(stdout.String(), "testnet/plimsoll-") {
		t.Fatalf("backup -list: exit %d, %q %s", code, stdout.String(), stderr.String())
	}

	t.Setenv("DATABASE_URL", url("target"))
	if code := run(runRestoreCommand); code != 0 || !strings.Contains(stdout.String(), "1 rows in") {
		t.Fatalf("restore: exit %d, %q %s", code, stdout.String(), stderr.String())
	}
	target, err := pgx.Connect(ctx, url("target"))
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close(ctx)
	// The report's month had no partition in the new database.
	var n int
	if err := target.QueryRow(ctx, `SELECT count(*) FROM reserve_reports_2025_03 WHERE event_id = 'e1'`).Scan(&n); err != nil || n != 1 {
		t.Errorf("restored report in its month's partition: %d, %v", n, err)
	}

	if code := run(runRestoreCommand); code != 1 || !strings.Contains(stderr.String(), "-force") {
		t.Errorf("restore over rows: exit %d, %s", code, stderr.String())
	}
	if code := run(runRestoreCommand, "-force"); code != 0 {
		t.Errorf("restore -force: exit %d, %s", code, stderr.String())
	}

	t.Setenv("BACKUP_S3_BUCKET", "")
	if code := run(runBackupCommand); code != 1 || !strings.Contains(stderr.String(), "BACKUP_S3_BUCKET") {
		t.Errorf("backup without a bucket: exit %d, %s", code, stderr.String())
	}
}
