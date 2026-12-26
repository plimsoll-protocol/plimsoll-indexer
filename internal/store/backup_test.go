package store

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

var backupTime = time.Date(2026, 12, 20, 3, 4, 5, 0, time.UTC)

func backupOf(t *testing.T, s *Store) ([]byte, BackupSummary) {
	t.Helper()
	var buf bytes.Buffer
	summary, err := s.WriteBackup(context.Background(), &buf, BackupInfo{Version: "test", CreatedAt: backupTime})
	if err != nil {
		t.Fatalf("backup: %v", err)
	}
	return buf.Bytes(), summary
}

// seedForBackup stores rows that are awkward to copy: text with COPY's own
// metacharacters, bytes, NULLs, a foreign key and a partitioned table.
func seedForBackup(t *testing.T, s *Store, url string) {
	t.Helper()
	at := time.Date(2026, 11, 24, 12, 0, 0, 123456000, time.UTC)
	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 10, at),
		supplyAt(t, "supply", testSAC, 1000, 10, 10, at, "hash"),
		reportAt(t, "report-nov", testSAC, coverage.TierTranscribed, 900, at, 11),
		reportAt(t, "report-jan", testSAC, coverage.TierTranscribed, 800, at.AddDate(0, -10, 0), 5))
	execSQL(t, url, `INSERT INTO breakdowns (hash, sac, body, created_at) VALUES ('hash', $1, $2, $3)`,
		testSAC, "tab\t newline\n backslash\\ \\N \\. é", at)
	execSQL(t, url, `INSERT INTO webhooks (id, url, secret_hash, secret_ciphertext) VALUES (41, 'https://x.example', 'h', '\x00ff5c0a')`)
	execSQL(t, url, `INSERT INTO webhook_dlq (webhook_id, payload, last_error, attempts) VALUES (41, '{"a":1}', 'boom', 5)`)
}

func TestBackupRoundTrip(t *testing.T) {
	ctx := context.Background()
	source, url := openStore(t)
	seedForBackup(t, source, url)
	archive, summary := backupOf(t, source)
	if summary.Rows["reserve_reports"] != 2 || summary.Rows["webhook_dlq"] != 1 {
		t.Fatalf("backup rows = %v", summary.Rows)
	}

	target, targetURL := openStore(t)
	restored, err := target.RestoreBackup(ctx, bytes.NewReader(archive), false)
	if err != nil {
		t.Fatalf("restore: %v", err)
	}
	if restored.TotalRows() != summary.TotalRows() || restored.Version != "test" || !restored.CreatedAt.Equal(backupTime) {
		t.Errorf("restored %+v, want %+v", restored, summary)
	}

	// Backing the copy up again must give every table the same contents.
	again, _ := backupOf(t, target)
	want, got := entriesOf(t, archive), entriesOf(t, again)
	if len(want) != len(got) {
		t.Fatalf("copy has %d entries, source %d", len(got), len(want))
	}
	for name, body := range want {
		if sortedLines(got[name]) != sortedLines(body) {
			t.Errorf("%s differs:\n%s\nwant:\n%s", name, got[name], body)
		}
	}

	if latest, err := target.LatestSupply(ctx, testSAC); err != nil || latest == nil || latest.Amount.Int64() != 1000 {
		t.Errorf("latest supply after restore = %+v, %v", latest, err)
	}
	// New ids continue after the restored ones.
	execSQL(t, targetURL, `INSERT INTO webhooks (url, secret_hash, secret_ciphertext) VALUES ('https://y.example', 'h', '\x00')`)
	if n := countRows(t, target, "webhooks WHERE id = 42"); n != 1 {
		t.Error("the id sequence was not moved past the restored rows")
	}
}

func entriesOf(t *testing.T, archive []byte) map[string]string {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gz)
	out := map[string]string{}
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		out[h.Name] = string(body)
	}
}

// sortedLines ignores row order, which COPY does not promise.
func sortedLines(s string) string {
	lines := strings.Split(s, "\n")
	for i := range lines {
		for j := i + 1; j < len(lines); j++ {
			if lines[j] < lines[i] {
				lines[i], lines[j] = lines[j], lines[i]
			}
		}
	}
	return strings.Join(lines, "\n")
}

func TestBackupSplitsLargeTables(t *testing.T) {
	source, url := openStore(t)
	execSQL(t, url, `INSERT INTO breakdowns (hash, sac, body)
		SELECT 'h' || i, 'CSAC', repeat(md5(i::text), 4000) FROM generate_series(1, 100) i`)
	archive, _ := backupOf(t, source)
	if entries := entriesOf(t, archive); entries["tables/breakdowns/000002.copy"] == "" {
		t.Fatal("a 12 MB table was stored as one chunk")
	}
	target, _ := openStore(t)
	if _, err := target.RestoreBackup(context.Background(), bytes.NewReader(archive), false); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, target, `breakdowns WHERE body = repeat(md5(substr(hash, 2)), 4000)`); n != 100 {
		t.Errorf("%d breakdowns restored intact, want 100", n)
	}
}

func TestRestoreNeedsForceOnANonEmptyDatabase(t *testing.T) {
	ctx := context.Background()
	source, url := openStore(t)
	seedForBackup(t, source, url)
	archive, _ := backupOf(t, source)

	target, targetURL := openStore(t)
	execSQL(t, targetURL, `INSERT INTO breakdowns (hash, sac, body) VALUES ('mine', 'C', 'x')`)
	if _, err := target.RestoreBackup(ctx, bytes.NewReader(archive), false); !errors.Is(err, ErrNotEmpty) {
		t.Fatalf("restore over rows = %v, want ErrNotEmpty", err)
	}
	if n := countRows(t, target, "breakdowns WHERE hash = 'mine'"); n != 1 {
		t.Fatal("a refused restore deleted rows")
	}
	if _, err := target.RestoreBackup(ctx, bytes.NewReader(archive), true); err != nil {
		t.Fatalf("forced restore: %v", err)
	}
	if n := countRows(t, target, "breakdowns WHERE hash = 'mine'"); n != 0 {
		t.Error("a forced restore kept rows the backup does not have")
	}
}

// However a backup is damaged, a forced restore must leave the rows it would
// have replaced.
func TestRestoreRefusesDamagedBackups(t *testing.T) {
	source, url := openStore(t)
	seedForBackup(t, source, url)
	archive, _ := backupOf(t, source)

	withoutTrailer := rewriteArchive(t, archive, func(name, body string) (string, bool) { return body, name != backupCompleteName })
	missingTable := rewriteArchive(t, archive, func(name, body string) (string, bool) {
		return body, !strings.HasPrefix(name, "tables/breakdowns/")
	})
	otherSchema := rewriteArchive(t, archive, func(name, body string) (string, bool) {
		return strings.Replace(body, "partition_reserve_reports", "something_else", 1), true
	})
	corrupt := bytes.Clone(archive)
	corrupt[len(corrupt)-6] ^= 0xff // Inside gzip's checksum.

	target, targetURL := openStore(t)
	execSQL(t, targetURL, `INSERT INTO breakdowns (hash, sac, body) VALUES ('mine', 'C', 'x')`)
	for name, damaged := range map[string][]byte{
		"cut in half":   archive[:len(archive)/2],
		"cut at end":    archive[:len(archive)-4],
		"bad checksum":  corrupt,
		"no trailer":    withoutTrailer,
		"missing table": missingTable,
		"other schema":  otherSchema,
		"not a backup":  []byte("hello"),
		"empty":         nil,
	} {
		if _, err := target.RestoreBackup(context.Background(), bytes.NewReader(damaged), true); err == nil {
			t.Errorf("%s: restore succeeded", name)
		}
		if n := countRows(t, target, "breakdowns WHERE hash = 'mine'"); n != 1 {
			t.Fatalf("%s: a failed restore changed the database", name)
		}
	}
}

func rewriteArchive(t *testing.T, archive []byte, edit func(name, body string) (string, bool)) []byte {
	t.Helper()
	gr, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatal(err)
	}
	tr := tar.NewReader(gr)
	var out bytes.Buffer
	gw := gzip.NewWriter(&out)
	tw := tar.NewWriter(gw)
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		edited, keep := edit(h.Name, string(body))
		if !keep {
			continue
		}
		if err := writeBackupEntry(tw, h.Name, backupTime, []byte(edited)); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(tw.Close(), gw.Close()); err != nil {
		t.Fatal(err)
	}
	return out.Bytes()
}

func TestOnlyOneBackupAtATime(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := lockBackup(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.WriteBackup(ctx, io.Discard, BackupInfo{}); !errors.Is(err, ErrBackupRunning) {
		t.Errorf("second backup = %v, want ErrBackupRunning", err)
	}
}

func TestBackupReportsAWriterThatFails(t *testing.T) {
	s, _ := openStore(t)
	full := errors.New("disk full")
	if _, err := s.WriteBackup(context.Background(), failingWriter{full}, BackupInfo{}); !errors.Is(err, full) {
		t.Errorf("backup = %v, want %v", err, full)
	}
	if err := s.Ping(context.Background()); err != nil {
		t.Errorf("store unusable after a failed backup: %v", err)
	}
}

type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) { return 0, w.err }
