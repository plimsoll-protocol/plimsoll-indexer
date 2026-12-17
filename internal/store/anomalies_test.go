package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// anomalyNow is the end of the summary window every test here reads.
var anomalyNow = time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)

var seedSeq int

func seedSnapshot(t *testing.T, s *Store, sac string, ledger int64, amount string, postedAt time.Time) {
	t.Helper()
	seedSeq++
	_, err := s.pool.Exec(context.Background(), `
		INSERT INTO supply_snapshots
		  (event_id, sac, amount, at_ledger, breakdown_hash, poster, posted_ledger, posted_at, tx_hash, source)
		VALUES ($1, $2, $3::numeric, $4, 'hash', 'GPOSTER', $4, $5, $6, 'event')`,
		fmt.Sprintf("snap-%06d", seedSeq), sac, amount, ledger, postedAt, fmt.Sprintf("tx-%s-%d", sac, ledger))
	if err != nil {
		t.Fatalf("seed snapshot: %v", err)
	}
}

func seedReport(t *testing.T, s *Store, sac string, tier int16, amount string, asOf, postedAt time.Time, docCheck *string) {
	t.Helper()
	seedSeq++
	_, err := s.pool.Exec(context.Background(), `
		INSERT INTO reserve_reports
		  (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash, source, doc_check)
		VALUES ($1, $2, $3, $4::numeric, $5, 'GREPORTER', 'dochash', 'https://docs.example/r.pdf', 1, $6, 'tx', 'event', $7)`,
		fmt.Sprintf("report-%06d", seedSeq), sac, tier, amount, asOf, postedAt, docCheck)
	if err != nil {
		t.Fatalf("seed report: %v", err)
	}
}

func TestSupplyDrops(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	listAsset(t, s, "CA", "PUSD", anomalyNow.Add(-90*24*time.Hour))
	seedSnapshot(t, s, "CA", 1, "1000", anomalyNow.Add(-48*time.Hour))
	seedSnapshot(t, s, "CA", 2, "700", anomalyNow.Add(-2*time.Hour)) // -30.00%
	seedSnapshot(t, s, "CA", 3, "690", anomalyNow.Add(-time.Hour))   // -1.42%
	seedSnapshot(t, s, "CB", 5, "100", anomalyNow.Add(-3*time.Hour)) // no previous snapshot
	seedSnapshot(t, s, "CC", 7, "3", anomalyNow.Add(-30*time.Hour))  // before the window
	seedSnapshot(t, s, "CC", 8, "2", anomalyNow.Add(-4*time.Hour))   // -33.33%, rounded down
	seedSnapshot(t, s, "CD", 1, "10", anomalyNow.Add(-5*time.Hour))
	seedSnapshot(t, s, "CD", 2, "1", anomalyNow) // at the window's end: excluded
	seedSnapshot(t, s, "CE", 1, "0", anomalyNow.Add(-5*time.Hour))
	seedSnapshot(t, s, "CE", 2, "0", anomalyNow.Add(-time.Hour)) // from zero: no drop
	seedSnapshot(t, s, "CF", 1, "170141183460469231731687303715884105727", anomalyNow.Add(-5*time.Hour))
	seedSnapshot(t, s, "CF", 2, "85070591730234615865843651857942052863", anomalyNow.Add(-time.Hour))

	start := anomalyNow.Add(-24 * time.Hour)
	drops, total, err := s.SupplyDrops(ctx, start, anomalyNow, 2000, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 3 || len(drops) != 3 {
		t.Fatalf("total=%d %+v", total, drops)
	}
	// i128 amounts survive exactly; the halved maximum is a 50.00% drop.
	if drops[0].SAC != "CF" || drops[0].DropBps != 5000 ||
		drops[0].Previous.String() != "170141183460469231731687303715884105727" {
		t.Errorf("CF %+v", drops[0])
	}
	if drops[1].SAC != "CC" || drops[1].DropBps != 3333 || drops[1].Previous.String() != "3" || drops[1].Current.String() != "2" {
		t.Errorf("CC %+v", drops[1])
	}
	if d := drops[2]; d.SAC != "CA" || d.Code != "PUSD" || d.DropBps != 3000 || d.AtLedger != 2 ||
		d.TxHash != "tx-CA-2" || d.PostedAt.Location() != time.UTC {
		t.Errorf("CA %+v", d)
	}

	drops, total, _ = s.SupplyDrops(ctx, start, anomalyNow, 2000, 1)
	if total != 3 || len(drops) != 1 {
		t.Fatalf("limited: total=%d len=%d", total, len(drops))
	}
	if _, total, _ = s.SupplyDrops(ctx, start, anomalyNow, 100, 10); total != 4 {
		t.Fatalf("a 1%% threshold should also catch CA's 1.42%% drop; total=%d", total)
	}
}

func TestFailedDocChecks(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	listAsset(t, s, "CA", "PUSD", anomalyNow.Add(-90*24*time.Hour))
	mismatch, unreachable, match := strPtr("mismatch"), strPtr("unreachable"), strPtr("match")
	seedReport(t, s, "CA", 3, "1", anomalyNow, anomalyNow.Add(-time.Hour), mismatch)
	seedReport(t, s, "CA", 1, "1", anomalyNow, anomalyNow.Add(-2*time.Hour), unreachable)
	seedReport(t, s, "CA", 2, "1", anomalyNow, anomalyNow.Add(-3*time.Hour), match)
	seedReport(t, s, "CA", 2, "1", anomalyNow, anomalyNow.Add(-4*time.Hour), nil)
	seedReport(t, s, "CA", 2, "1", anomalyNow, anomalyNow.Add(-25*time.Hour), mismatch)

	got, total, err := s.FailedDocChecks(ctx, anomalyNow.Add(-24*time.Hour), anomalyNow, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(got) != 2 || got[0].Result != "mismatch" || got[0].Tier != 3 || got[0].Code != "PUSD" ||
		got[1].Result != "unreachable" || got[1].DocURI != "https://docs.example/r.pdf" {
		t.Fatalf("total=%d %+v", total, got)
	}
}

func TestStaleSupplies(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	old := anomalyNow.Add(-90 * 24 * time.Hour)
	cutoff := anomalyNow.Add(-24 * time.Hour)
	for _, a := range []struct{ sac, code string }{
		{"CA", "STALE"}, {"CB", "FRESH"}, {"CC", "NEVER"}, {"CE", "FROZEN"}, {"CF", "ALIASED"},
	} {
		listAsset(t, s, a.sac, a.code, old)
	}
	listAsset(t, s, "CD", "BRANDNEW", anomalyNow.Add(-time.Hour))
	seedSnapshot(t, s, "CA", 4, "1", anomalyNow.Add(-30*time.Hour))
	seedSnapshot(t, s, "CB", 4, "1", anomalyNow.Add(-time.Hour))
	seedSnapshot(t, s, "CE", 4, "1", anomalyNow.Add(-30*time.Hour))
	seedSnapshot(t, s, "CF", 4, "1", anomalyNow.Add(-30*time.Hour))
	applyAssetEvents(t, s,
		soroban.AssetFrozen{Meta: assetEventMeta(10, 1), SAC: "CE"},
		aliasEvent("CF", "CB", 11, 1),
	)

	got, total, err := s.StaleSupplies(ctx, cutoff, 10)
	if err != nil {
		t.Fatal(err)
	}
	// Never posted first, then oldest.
	if total != 2 || len(got) != 2 || got[0].SAC != "CC" || got[0].LastPostedAt != nil || got[0].LastLedger != nil ||
		got[1].SAC != "CA" || got[1].Code != "STALE" || *got[1].LastLedger != 4 ||
		!got[1].LastPostedAt.Equal(anomalyNow.Add(-30*time.Hour)) {
		t.Fatalf("total=%d %+v", total, got)
	}
}

func TestDisputesOpenedAndFreezesIn(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	listAsset(t, s, "CA", "PUSD", anomalyNow.Add(-90*24*time.Hour))
	for i, openedAt := range []time.Time{anomalyNow.Add(-time.Hour), anomalyNow.Add(-2 * time.Hour), anomalyNow.Add(-30 * time.Hour)} {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO disputes (event_id, sac, report_as_of, reporter, disputer, status, hold_until_ledger, opened_ledger, opened_at)
			VALUES ($1, 'CA', $2, 'GREPORTER', 'GWATCHER', $3, 900, 10, $4)`,
			fmt.Sprintf("dispute-%d", i), anomalyNow.Add(-48*time.Hour), []string{"open", "resolved", "open"}[i], openedAt)
		if err != nil {
			t.Fatal(err)
		}
	}
	disputes, total, err := s.DisputesOpened(ctx, anomalyNow.Add(-24*time.Hour), anomalyNow, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || disputes[0].Status != "open" || disputes[1].Status != "resolved" ||
		disputes[0].Code != "PUSD" || disputes[0].HoldUntilLedger != 900 || disputes[0].Disputer != "GWATCHER" {
		t.Fatalf("total=%d %+v", total, disputes)
	}

	inWindow := assetEventMeta(10, 1)
	inWindow.ClosedAt = anomalyNow.Add(-time.Hour)
	before := assetEventMeta(9, 1)
	before.ClosedAt = anomalyNow.Add(-48 * time.Hour)
	lifted := assetEventMeta(11, 1)
	lifted.ClosedAt = anomalyNow.Add(-30 * time.Minute)
	thawed := assetEventMeta(8, 1)
	thawed.ClosedAt = anomalyNow.Add(-2 * time.Hour)
	applyAssetEvents(t, s,
		soroban.AssetFrozen{Meta: before, SAC: "COLD"},
		soroban.AssetFrozen{Meta: thawed, SAC: "CTHAW"},
		soroban.AssetFrozen{Meta: inWindow, SAC: "CA", Reason: strPtr("migration")},
		soroban.AssetUnfrozen{Meta: lifted, SAC: "CTHAW"},
	)
	freezes, total, err := s.FreezesIn(ctx, anomalyNow.Add(-24*time.Hour), anomalyNow, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || freezes[0].SAC != "CA" || freezes[0].Code != "PUSD" || *freezes[0].Reason != "migration" {
		t.Fatalf("total=%d %+v", total, freezes)
	}
}

func TestWebhookDeadLetters(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	var a, b int64
	for url, id := range map[string]*int64{"https://a.example/hook?token=x": &a, "https://b.example/hook": &b} {
		if err := s.pool.QueryRow(ctx, `
			INSERT INTO webhooks (url, secret_hash, secret_ciphertext) VALUES ($1, 'h', '\x00') RETURNING id`, url).Scan(id); err != nil {
			t.Fatal(err)
		}
	}
	dlq := func(webhook int64, lastError string, failedAt time.Time) {
		if _, err := s.pool.Exec(ctx, `
			INSERT INTO webhook_dlq (webhook_id, payload, last_error, attempts, failed_at)
			VALUES ($1, '\x7b7d', $2, 5, $3)`, webhook, lastError, failedAt); err != nil {
			t.Fatal(err)
		}
	}
	dlq(a, "HTTP 500", anomalyNow.Add(-3*time.Hour))
	dlq(a, "timeout", anomalyNow.Add(-time.Hour))
	dlq(b, "HTTP 404", anomalyNow.Add(-2*time.Hour))
	dlq(b, "HTTP 410", anomalyNow.Add(-26*time.Hour))

	got, total, err := s.WebhookDeadLetters(ctx, anomalyNow.Add(-24*time.Hour), anomalyNow, 10)
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(got) != 2 {
		t.Fatalf("total=%d %+v", total, got)
	}
	if got[0].WebhookID != a || got[0].Count != 2 || got[0].LastError != "timeout" ||
		!got[0].LastFailedAt.Equal(anomalyNow.Add(-time.Hour)) || got[0].URL != "https://a.example/hook?token=x" {
		t.Errorf("a %+v", got[0])
	}
	if got[1].WebhookID != b || got[1].Count != 1 || got[1].LastError != "HTTP 404" {
		t.Errorf("b %+v", got[1])
	}
}

func TestCoverageInputs(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	old := anomalyNow.Add(-90 * 24 * time.Hour)
	listAsset(t, s, "CA", "PUSD", old)
	listAsset(t, s, "CB", "NOSUPPLY", old)
	listAsset(t, s, "CC", "NOTHING", old)
	listAsset(t, s, "CD", "FROZEN", old)
	asOf := anomalyNow.Add(-time.Hour)
	seedSnapshot(t, s, "CA", 9, "1000", asOf)
	seedReport(t, s, "CA", 1, "990", asOf, asOf, nil)
	seedReport(t, s, "CA", 3, "1200", asOf.Add(-time.Hour), asOf, nil)
	seedReport(t, s, "CB", 2, "5", asOf, asOf, nil)
	seedSnapshot(t, s, "CD", 9, "10", asOf)
	applyAssetEvents(t, s, soroban.AssetFrozen{Meta: assetEventMeta(10, 1), SAC: "CD"})
	if _, err := s.pool.Exec(ctx, `REFRESH MATERIALIZED VIEW latest_coverage`); err != nil {
		t.Fatal(err)
	}

	inputs, err := s.CoverageInputs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(inputs) != 3 || inputs[0].SAC != "CA" || inputs[1].SAC != "CB" || inputs[2].SAC != "CC" {
		t.Fatalf("inputs %+v", inputs)
	}
	ca := inputs[0]
	if ca.Supply == nil || ca.Supply.Amount.String() != "1000" || ca.Supply.Ledger != 9 || len(ca.Reports) != 2 ||
		ca.Reports[3].Amount.String() != "1200" || ca.Reports[1].Tier != 1 {
		t.Fatalf("CA %+v", ca)
	}
	// The newest report counts, as on chain: 99.00%.
	if r := coverage.Compute(ca.Supply, ca.Reports, coverage.TierTranscribed); r == nil || r.Bps != 9900 || r.Tier != 1 {
		t.Fatalf("coverage %+v", r)
	}
	if inputs[1].Supply != nil || len(inputs[1].Reports) != 1 {
		t.Errorf("CB %+v", inputs[1])
	}
	if inputs[2].Supply != nil || len(inputs[2].Reports) != 0 {
		t.Errorf("CC %+v", inputs[2])
	}
}

func TestAnomalyEmailClaimSendsEachWindowOnce(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	end := anomalyNow
	start := end.Add(-24 * time.Hour)
	now := end.Add(time.Minute)
	lease := now.Add(10 * time.Minute)

	attempt, ok, err := s.ClaimAnomalyEmail(ctx, start, end, now, lease, 3)
	if err != nil || !ok || attempt != 1 {
		t.Fatalf("first claim: %d %v %v", attempt, ok, err)
	}
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, start, end, now, lease, 3); ok {
		t.Fatal("a held claim was taken again")
	}

	// A failure holds the window until RetryAfter.
	retryAt := now.Add(15 * time.Minute)
	if err := s.FinishAnomalyEmail(ctx, end, AnomalyEmailOutcome{
		Status: AnomalyEmailFailed, Provider: "sendgrid", Error: "503", FinishedAt: now, RetryAfter: retryAt,
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, start, end, retryAt.Add(-time.Second), lease, 3); ok {
		t.Fatal("claimed before the retry delay")
	}
	attempt, ok, err = s.ClaimAnomalyEmail(ctx, start, end, retryAt, retryAt.Add(10*time.Minute), 3)
	if err != nil || !ok || attempt != 2 {
		t.Fatalf("retry claim: %d %v %v", attempt, ok, err)
	}
	if err := s.FinishAnomalyEmail(ctx, end, AnomalyEmailOutcome{
		Status: AnomalyEmailSent, Provider: "sendgrid", Recipients: 2, Anomalies: 5, MessageID: "m-1", FinishedAt: retryAt,
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, start, end, retryAt.Add(24*time.Hour), lease, 3); ok {
		t.Fatal("a sent window was claimed again")
	}
	run, err := s.AnomalyEmailRunFor(ctx, end)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != AnomalyEmailSent || run.Attempts != 2 || run.MessageID != "m-1" || run.Recipients != 2 ||
		run.Anomalies != 5 || run.LastError != "" || !run.WindowStart.Equal(start) || run.FinishedAt == nil {
		t.Fatalf("run %+v", run)
	}
	// Finishing without holding the claim is an error.
	if err := s.FinishAnomalyEmail(ctx, end, AnomalyEmailOutcome{Status: AnomalyEmailSent, FinishedAt: now}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("finish without claim: %v", err)
	}
	if _, err := s.AnomalyEmailRunFor(ctx, end.Add(time.Hour)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown window: %v", err)
	}
}

func TestAnomalyEmailClaimStopsAtMaxAttemptsAndAfterSkips(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	end := anomalyNow
	start := end.Add(-24 * time.Hour)
	now := end
	for i := 1; i <= 2; i++ {
		attempt, ok, err := s.ClaimAnomalyEmail(ctx, start, end, now, now, 2)
		if err != nil || !ok || attempt != i {
			t.Fatalf("claim %d: %d %v %v", i, attempt, ok, err)
		}
		if err := s.FinishAnomalyEmail(ctx, end, AnomalyEmailOutcome{Status: AnomalyEmailFailed, FinishedAt: now}); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, start, end, now.Add(time.Hour), now.Add(time.Hour), 2); ok {
		t.Fatal("claimed past max attempts")
	}

	next := end.Add(24 * time.Hour)
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, end, next, next, next, 2); !ok {
		t.Fatal("next window not claimable")
	}
	if err := s.FinishAnomalyEmail(ctx, next, AnomalyEmailOutcome{Status: AnomalyEmailSkipped, FinishedAt: next}); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := s.ClaimAnomalyEmail(ctx, end, next, next.Add(time.Hour), next.Add(time.Hour), 2); ok {
		t.Fatal("a skipped window was claimed again")
	}
	if err := s.FinishAnomalyEmail(ctx, next, AnomalyEmailOutcome{Status: "sending"}); err == nil {
		t.Fatal("finish accepted a non-final status")
	}
}

func TestAnomalyEmailClaimIsExclusiveAcrossInstances(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	end := anomalyNow
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := 0
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, ok, err := s.ClaimAnomalyEmail(ctx, end.Add(-24*time.Hour), end, end, end.Add(time.Minute), 5)
			if err != nil {
				t.Error(err)
				return
			}
			if ok {
				mu.Lock()
				claimed++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if claimed != 1 {
		t.Fatalf("%d instances claimed the window, want 1", claimed)
	}
}
