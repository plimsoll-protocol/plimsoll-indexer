package store

import (
	"context"
	"io/fs"
	"regexp"
	"slices"
	"testing"
	"testing/fstest"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
)

// scannedPartition matches the partition of a plan's scan node.
var scannedPartition = regexp.MustCompile(` on (reserve_reports_[0-9a-z_]+)`)

// migrationsBefore is the embedded migrations older than version.
func migrationsBefore(t *testing.T, version int) fs.FS {
	t.Helper()
	all, err := loadMigrations(migrationsFS())
	if err != nil {
		t.Fatal(err)
	}
	out := fstest.MapFS{}
	for _, m := range all {
		if m.Version < version {
			out[m.key()+".sql"] = &fstest.MapFile{Data: []byte(m.SQL)}
		}
	}
	return out
}

func partitionNames(t *testing.T, s *Store) []string {
	t.Helper()
	partitions, err := s.reportPartitions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, p := range partitions {
		names = append(names, p.Name)
	}
	return names
}

func countRows(t *testing.T, s *Store, from string) int {
	t.Helper()
	var n int
	if err := s.pool.QueryRow(context.Background(), `SELECT count(*) FROM `+from).Scan(&n); err != nil {
		t.Fatalf("count %s: %v", from, err)
	}
	return n
}

func TestPartitionMigrationKeepsExistingReports(t *testing.T) {
	ctx := context.Background()
	url := newDatabase(t)
	if err := migrate(ctx, testPool(t, url), migrationsBefore(t, 17)); err != nil {
		t.Fatalf("migrate to 0016: %v", err)
	}
	// The last and first instants around a month boundary.
	execSQL(t, url, `
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash, doc_check, protocol_version)
		VALUES
		  ('e1', 'CSAC', 1, 10, '2026-03-31T23:59:59.999999Z', 'G', 'h', 'u', 1, '2026-03-31T23:59:59.999999Z', 't', 'ok', '1.2.3'),
		  ('e2', 'CSAC', 1, 20, '2026-04-01T00:00:00Z', 'G', 'h', 'u', 2, '2026-04-01T00:00:00Z', 't', NULL, NULL)`)

	s, err := Open(ctx, url)
	if err != nil {
		t.Fatalf("migrate to 0017: %v", err)
	}
	defer s.Close()

	names := partitionNames(t, s)
	for _, want := range []string{"reserve_reports_2026_03", "reserve_reports_2026_04"} {
		if !slices.Contains(names, want) {
			t.Fatalf("partitions %v, want %s among them", names, want)
		}
		if n := countRows(t, s, want); n != 1 {
			t.Errorf("%s has %d rows, want 1", want, n)
		}
	}
	if n := countRows(t, s, "reserve_reports_default"); n != 0 {
		t.Errorf("default partition has %d rows, want 0", n)
	}
	var check, version string
	if err := s.pool.QueryRow(ctx, `SELECT doc_check, protocol_version FROM reserve_reports WHERE event_id = 'e1'`).
		Scan(&check, &version); err != nil || check != "ok" || version != "1.2.3" {
		t.Errorf("e1 columns = %q, %q, %v", check, version, err)
	}
	latest, err := s.LatestReports(ctx, "CSAC")
	if err != nil || latest[1].Amount == nil || latest[1].Amount.Int64() != 20 {
		t.Errorf("latest reports = %+v, %v", latest, err)
	}
}

func TestEnsureReportPartitions(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	old := time.Date(2025, 1, 15, 0, 0, 0, 0, time.UTC)
	applyForTest(t, s, reportAt(t, "old", testSAC, coverage.TierTranscribed, 5, old, 10))
	if n := countRows(t, s, "reserve_reports_default"); n != 1 {
		t.Fatalf("default partition has %d rows, want the report of a month without one", n)
	}

	// December, so that months ahead cross the year.
	now := time.Date(2030, 12, 31, 23, 0, 0, 0, time.UTC)
	created, err := s.EnsureReportPartitions(ctx, now, 2)
	if err != nil {
		t.Fatal(err)
	}
	if created != 4 {
		t.Errorf("created %d partitions, want 4", created)
	}
	names := partitionNames(t, s)
	for _, want := range []string{"reserve_reports_2025_01", "reserve_reports_2030_12", "reserve_reports_2031_01", "reserve_reports_2031_02"} {
		if !slices.Contains(names, want) {
			t.Errorf("partitions %v, want %s among them", names, want)
		}
	}
	if d, m := countRows(t, s, "reserve_reports_default"), countRows(t, s, "reserve_reports_2025_01"); d != 0 || m != 1 {
		t.Errorf("default has %d rows and 2025-01 %d, want 0 and 1", d, m)
	}
	if created, err = s.EnsureReportPartitions(ctx, now, 2); err != nil || created != 0 {
		t.Errorf("second run created %d, %v; want 0", created, err)
	}

	// The key includes posted_at now, and an event must still be stored once.
	applyForTest(t, s, reportAt(t, "old", testSAC, coverage.TierTranscribed, 5, old, 10))
	applyForTest(t, s, reportAt(t, "old", testSAC, coverage.TierTranscribed, 5, old.AddDate(0, 3, 0), 10))
	if n := countRows(t, s, "reserve_reports"); n != 1 {
		t.Errorf("event stored %d times, want once", n)
	}
}

func TestDateBoundedReportQueryOpensOnlyItsMonth(t *testing.T) {
	s, url := openStore(t)
	if _, err := s.EnsureReportPartitions(context.Background(), time.Date(2030, 5, 1, 0, 0, 0, 0, time.UTC), 2); err != nil {
		t.Fatal(err)
	}
	plan := queryPlan(t, connect(t, url), `
		SELECT * FROM reserve_reports WHERE posted_at >= '2030-06-01Z' AND posted_at < '2030-07-01Z'`)
	scans := scannedPartition.FindAllStringSubmatch(plan, -1)
	if len(scans) != 1 || scans[0][1] != "reserve_reports_2030_06" {
		t.Fatalf("query is not limited to June's partition:\n%s", plan)
	}
}

func TestPruneDropsExpiredMonths(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := func(month time.Month, day int) time.Time { return time.Date(2025, month, day, 0, 0, 0, 0, time.UTC) }
	applyForTest(t, s,
		listed(t, testSAC, "PUSD", 1, at(1, 1)),
		reportAt(t, "jan", testSAC, coverage.TierTranscribed, 1, at(1, 10), 1),
		reportAt(t, "feb", testSAC, coverage.TierTranscribed, 2, at(2, 10), 2),
		reportAt(t, "mar-old", testSAC, coverage.TierTranscribed, 3, at(3, 1), 3),
		reportAt(t, "mar-new", testSAC, coverage.TierTranscribed, 4, at(3, 20), 4))
	if _, err := s.EnsureReportPartitions(ctx, time.Now(), 0); err != nil {
		t.Fatal(err)
	}

	result, err := s.Prune(ctx, at(3, 10))
	if err != nil {
		t.Fatal(err)
	}
	if result.ReserveReports != 3 {
		t.Errorf("pruned %d reports, want 3", result.ReserveReports)
	}
	names := partitionNames(t, s)
	if slices.Contains(names, "reserve_reports_2025_01") || slices.Contains(names, "reserve_reports_2025_02") {
		t.Errorf("expired months still have partitions: %v", names)
	}
	if !slices.Contains(names, "reserve_reports_2025_03") {
		t.Errorf("the month of the cutoff lost its partition: %v", names)
	}
	if n := countRows(t, s, "reserve_reports"); n != 1 {
		t.Errorf("%d reports left, want 1", n)
	}
}

// A backup reads the table for as long as it runs. Retention must neither fail
// nor wait for it.
func TestPruneDeletesRowsWhenAPartitionIsInUse(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	old := time.Date(2025, 1, 10, 0, 0, 0, 0, time.UTC)
	applyForTest(t, s, reportAt(t, "jan", testSAC, coverage.TierTranscribed, 1, old, 1))
	if _, err := s.EnsureReportPartitions(ctx, time.Now(), 0); err != nil {
		t.Fatal(err)
	}
	reader, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Rollback(ctx) }()
	if _, err := reader.Exec(ctx, `SELECT count(*) FROM reserve_reports`); err != nil {
		t.Fatal(err)
	}

	cutoff := old.AddDate(0, 6, 0)
	result, err := s.Prune(ctx, cutoff)
	if err != nil {
		t.Fatalf("prune during a read: %v", err)
	}
	if result.ReserveReports != 1 {
		t.Errorf("pruned %d reports, want 1", result.ReserveReports)
	}
	if !slices.Contains(partitionNames(t, s), "reserve_reports_2025_01") {
		t.Error("partition was dropped while in use")
	}

	if err := reader.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Prune(ctx, cutoff); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(partitionNames(t, s), "reserve_reports_2025_01") {
		t.Error("the next prune left the empty partition")
	}
}
