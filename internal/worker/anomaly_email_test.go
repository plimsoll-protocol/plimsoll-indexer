package worker

import (
	"context"
	"errors"
	"math/big"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/mailer"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// fakeAnomalyStore keeps anomaly_email_runs in memory with the same claim
// rules as the SQL, and serves canned anomaly rows.
type fakeAnomalyStore struct {
	mu   sync.Mutex
	runs map[time.Time]*fakeRun

	drops       []store.SupplyDrop
	docChecks   []store.DocCheckFailure
	stale       []store.StaleSupply
	disputes    []store.OpenedDispute
	freezes     []store.FrozenAsset
	deadLetters []store.DeadLetters
	inputs      []store.CoverageInput
	failQuery   error

	gotDropBps   int64
	gotStaleCut  time.Time
	gotLimit     int
	gotStart     time.Time
	gotEnd       time.Time
	finishErrors int
}

type fakeRun struct {
	start       time.Time
	status      string
	attempts    int
	lockedUntil time.Time
	outcome     store.AnomalyEmailOutcome
}

func newFakeAnomalyStore() *fakeAnomalyStore {
	return &fakeAnomalyStore{runs: map[time.Time]*fakeRun{}}
}

func (f *fakeAnomalyStore) ClaimAnomalyEmail(_ context.Context, start, end, now, lockedUntil time.Time, maxAttempts int) (int, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[end]
	if !ok {
		f.runs[end] = &fakeRun{start: start, status: store.AnomalyEmailSending, attempts: 1, lockedUntil: lockedUntil}
		return 1, true, nil
	}
	if r.status == store.AnomalyEmailSent || r.status == store.AnomalyEmailSkipped ||
		r.attempts >= maxAttempts || r.lockedUntil.After(now) {
		return 0, false, nil
	}
	r.status, r.lockedUntil = store.AnomalyEmailSending, lockedUntil
	r.attempts++
	return r.attempts, true, nil
}

func (f *fakeAnomalyStore) FinishAnomalyEmail(_ context.Context, end time.Time, o store.AnomalyEmailOutcome) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.runs[end]
	if !ok || r.status != store.AnomalyEmailSending {
		f.finishErrors++
		return store.ErrNotFound
	}
	r.status, r.outcome = o.Status, o
	r.lockedUntil = o.FinishedAt
	if o.Status == store.AnomalyEmailFailed && o.RetryAfter.After(r.lockedUntil) {
		r.lockedUntil = o.RetryAfter
	}
	return nil
}

func cappedRows[T any](rows []T, limit int) ([]T, int64) {
	if len(rows) > limit {
		return rows[:limit], int64(len(rows))
	}
	return rows, int64(len(rows))
}

func (f *fakeAnomalyStore) SupplyDrops(_ context.Context, start, end time.Time, minDropBps int64, limit int) ([]store.SupplyDrop, int64, error) {
	f.gotStart, f.gotEnd, f.gotDropBps, f.gotLimit = start, end, minDropBps, limit
	rows, total := cappedRows(f.drops, limit)
	return rows, total, f.failQuery
}

func (f *fakeAnomalyStore) FailedDocChecks(_ context.Context, _, _ time.Time, limit int) ([]store.DocCheckFailure, int64, error) {
	rows, total := cappedRows(f.docChecks, limit)
	return rows, total, nil
}

func (f *fakeAnomalyStore) StaleSupplies(_ context.Context, cutoff time.Time, limit int) ([]store.StaleSupply, int64, error) {
	f.gotStaleCut = cutoff
	rows, total := cappedRows(f.stale, limit)
	return rows, total, nil
}

func (f *fakeAnomalyStore) DisputesOpened(_ context.Context, _, _ time.Time, limit int) ([]store.OpenedDispute, int64, error) {
	rows, total := cappedRows(f.disputes, limit)
	return rows, total, nil
}

func (f *fakeAnomalyStore) FreezesIn(_ context.Context, _, _ time.Time, limit int) ([]store.FrozenAsset, int64, error) {
	rows, total := cappedRows(f.freezes, limit)
	return rows, total, nil
}

func (f *fakeAnomalyStore) WebhookDeadLetters(_ context.Context, _, _ time.Time, limit int) ([]store.DeadLetters, int64, error) {
	rows, total := cappedRows(append([]store.DeadLetters(nil), f.deadLetters...), limit)
	return rows, total, nil
}

func (f *fakeAnomalyStore) CoverageInputs(context.Context) ([]store.CoverageInput, error) {
	return f.inputs, nil
}

type fakeSender struct {
	mu   sync.Mutex
	sent []mailer.Message
	err  error
}

func (s *fakeSender) Provider() string { return "fake" }

func (s *fakeSender) Send(_ context.Context, m mailer.Message) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return "", s.err
	}
	s.sent = append(s.sent, m)
	return "msg-1", nil
}

func (s *fakeSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

type anomalyClock struct{ t time.Time }

func (c *anomalyClock) Now() time.Time { return c.t }

func bigAmount(s string) *big.Int {
	n, ok := new(big.Int).SetString(s, 10)
	if !ok {
		panic(s)
	}
	return n
}

func newAnomalyEmail(st *fakeAnomalyStore, sender *fakeSender, c *anomalyClock) *AnomalyEmail {
	return &AnomalyEmail{
		Store:            st,
		Sender:           sender,
		From:             "alerts@plimsoll.example",
		To:               []string{"ops@plimsoll.example"},
		SendAt:           8 * time.Hour,
		SendEmpty:        true,
		SubjectPrefix:    "[Plimsoll]",
		SupplyDropBps:    2000,
		CoverageMinBps:   10_000,
		StaleSupplyAfter: 24 * time.Hour,
		Now:              c.Now,
	}
}

func TestAnomalyWindow(t *testing.T) {
	w := &AnomalyEmail{SendAt: 8*time.Hour + 30*time.Minute}
	day := func(d, h, m int) time.Time { return time.Date(2026, 12, d, h, m, 0, 0, time.UTC) }
	cases := []struct {
		now        time.Time
		start, end time.Time
	}{
		{now: day(17, 9, 0), start: day(16, 8, 30), end: day(17, 8, 30)},
		{now: day(17, 8, 30), start: day(16, 8, 30), end: day(17, 8, 30)},
		{now: day(17, 8, 29), start: day(15, 8, 30), end: day(16, 8, 30)},
		{now: day(17, 0, 0), start: day(15, 8, 30), end: day(16, 8, 30)},
		// Another zone is read as the same instant in UTC.
		{now: day(17, 9, 0).In(time.FixedZone("UTC+5", 5*3600)), start: day(16, 8, 30), end: day(17, 8, 30)},
	}
	for _, tc := range cases {
		start, end := w.Window(tc.now)
		if !start.Equal(tc.start) || !end.Equal(tc.end) {
			t.Errorf("Window(%s) = %s..%s, want %s..%s", tc.now, start, end, tc.start, tc.end)
		}
	}
}

func TestAnomalyEmailSendsEachWindowOnce(t *testing.T) {
	st := newFakeAnomalyStore()
	st.drops = []store.SupplyDrop{{SAC: "CA", Code: "PUSD", Previous: bigAmount("1000000000"), Current: bigAmount("700000000"), DropBps: 3000, AtLedger: 9, PostedAt: time.Date(2026, 12, 17, 1, 0, 0, 0, time.UTC)}}
	sender := &fakeSender{}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 1, 0, 0, time.UTC)}
	w := newAnomalyEmail(st, sender, c)

	for i := 0; i < 3; i++ {
		if err := w.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		c.t = c.t.Add(time.Minute)
	}
	if sender.count() != 1 {
		t.Fatalf("sent %d messages, want 1", sender.count())
	}
	m := sender.sent[0]
	if m.Subject != "[Plimsoll] 1 anomaly in the 24h to 2026-12-17 08:00 UTC" {
		t.Errorf("subject %q", m.Subject)
	}
	if !strings.Contains(m.Text, "PUSD (CA): supply fell 30.00%, from 100 to 70") || m.HTML == "" {
		t.Errorf("body %q", m.Text)
	}
	run := st.runs[time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)]
	if run == nil || run.status != store.AnomalyEmailSent || run.outcome.MessageID != "msg-1" ||
		run.outcome.Anomalies != 1 || run.outcome.Recipients != 1 || run.outcome.Provider != "fake" {
		t.Fatalf("run %+v", run)
	}
	if !st.gotStart.Equal(time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)) || st.gotDropBps != 2000 ||
		st.gotLimit != defaultAnomalyItemLimit || !st.gotStaleCut.Equal(time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)) {
		t.Errorf("queried start=%s drop=%d limit=%d stale=%s", st.gotStart, st.gotDropBps, st.gotLimit, st.gotStaleCut)
	}

	// The next day's window is a new summary.
	c.t = time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if sender.count() != 2 {
		t.Fatalf("sent %d messages over two days, want 2", sender.count())
	}
}

func TestAnomalyEmailConcurrentInstancesSendOnce(t *testing.T) {
	st := newFakeAnomalyStore()
	sender := &fakeSender{}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := newAnomalyEmail(st, sender, c).Run(context.Background()); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if sender.count() != 1 {
		t.Fatalf("%d instances sent %d messages, want 1", 8, sender.count())
	}
}

func TestAnomalyEmailRetriesAFailedSendAfterTheDelay(t *testing.T) {
	st := newFakeAnomalyStore()
	sender := &fakeSender{err: errors.New("sendgrid: 503 Service Unavailable: try later")}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
	w := newAnomalyEmail(st, sender, c)
	w.RetryDelay = 15 * time.Minute
	w.MaxAttempts = 2
	end := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)

	err := w.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("error %v", err)
	}
	run := st.runs[end]
	if run.status != store.AnomalyEmailFailed || !strings.Contains(run.outcome.Error, "503") ||
		!run.lockedUntil.Equal(end.Add(15*time.Minute)) {
		t.Fatalf("run %+v", run)
	}

	// Before the delay nothing happens.
	c.t = end.Add(14 * time.Minute)
	if err := w.Run(context.Background()); err != nil {
		t.Fatalf("run during back-off: %v", err)
	}
	if run.attempts != 1 {
		t.Fatalf("attempts %d during back-off", run.attempts)
	}

	// After it, the second attempt succeeds.
	sender.err = nil
	c.t = end.Add(15 * time.Minute)
	if err := w.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if run.status != store.AnomalyEmailSent || run.attempts != 2 || sender.count() != 1 {
		t.Fatalf("run %+v, sent %d", run, sender.count())
	}
}

func TestAnomalyEmailGivesUpAfterMaxAttempts(t *testing.T) {
	st := newFakeAnomalyStore()
	sender := &fakeSender{err: errors.New("mailgun: 401 Unauthorized")}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
	w := newAnomalyEmail(st, sender, c)
	w.MaxAttempts = 3
	w.RetryDelay = time.Minute
	for i := 0; i < 10; i++ {
		_ = w.Run(context.Background())
		c.t = c.t.Add(time.Minute)
	}
	if run := st.runs[time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)]; run.attempts != 3 || run.status != store.AnomalyEmailFailed {
		t.Fatalf("run %+v", run)
	}
}

func TestAnomalyEmailRecordsQueryFailures(t *testing.T) {
	st := newFakeAnomalyStore()
	st.failQuery = errors.New("connection refused")
	sender := &fakeSender{}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)}
	if err := newAnomalyEmail(st, sender, c).Run(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
	run := st.runs[time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)]
	if run.status != store.AnomalyEmailFailed || !strings.Contains(run.outcome.Error, "connection refused") ||
		!run.lockedUntil.After(c.t) || sender.count() != 0 {
		t.Fatalf("run %+v, sent %d", run, sender.count())
	}
}

func TestAnomalyEmailEmptyDay(t *testing.T) {
	t.Run("sent when SendEmpty", func(t *testing.T) {
		st := newFakeAnomalyStore()
		sender := &fakeSender{}
		c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
		if err := newAnomalyEmail(st, sender, c).Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if sender.count() != 1 || !strings.Contains(sender.sent[0].Subject, "no anomalies") ||
			!strings.Contains(sender.sent[0].Text, "No anomalies were detected") {
			t.Fatalf("sent %+v", sender.sent)
		}
	})
	t.Run("skipped otherwise", func(t *testing.T) {
		st := newFakeAnomalyStore()
		sender := &fakeSender{}
		c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
		w := newAnomalyEmail(st, sender, c)
		w.SendEmpty = false
		if err := w.Run(context.Background()); err != nil {
			t.Fatal(err)
		}
		if sender.count() != 0 {
			t.Fatalf("sent %d", sender.count())
		}
		if run := st.runs[c.t]; run.status != store.AnomalyEmailSkipped {
			t.Fatalf("run %+v", run)
		}
		// A skipped window is not reconsidered.
		c.t = c.t.Add(time.Hour)
		st.drops = []store.SupplyDrop{{SAC: "CA", Previous: big.NewInt(10), Current: big.NewInt(1), DropBps: 9000}}
		if err := w.Run(context.Background()); err != nil || sender.count() != 0 {
			t.Fatalf("err %v, sent %d", err, sender.count())
		}
	})
}

func TestAnomalyEmailRequiresStoreAndSender(t *testing.T) {
	if err := (&AnomalyEmail{}).Run(context.Background()); err == nil {
		t.Fatal("expected an error")
	}
}

func tierReport(tier uint32, amt string, asOf time.Time) coverage.Report {
	return coverage.Report{Tier: tier, Amount: bigAmount(amt), AsOf: asOf}
}

func TestCollectComputesShortfallsWithTheContractRules(t *testing.T) {
	asOf := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	supply := func(amt string) *coverage.Supply {
		return &coverage.Supply{Amount: bigAmount(amt), PostedAt: asOf}
	}
	st := newFakeAnomalyStore()
	st.inputs = []store.CoverageInput{
		// The newest report wins whatever its tier: 95% here, not the older
		// auditor report's 120%.
		{SAC: "CB", Code: "BBB", Supply: supply("1000"), Reports: map[uint32]coverage.Report{
			coverage.TierAuditorSigned: tierReport(coverage.TierAuditorSigned, "1200", asOf.Add(-time.Hour)),
			coverage.TierTranscribed:   tierReport(coverage.TierTranscribed, "950", asOf),
		}},
		// Equal as_of goes to the stronger tier: 100%, covered.
		{SAC: "CC", Code: "CCC", Supply: supply("1000"), Reports: map[uint32]coverage.Report{
			coverage.TierAuditorSigned: tierReport(coverage.TierAuditorSigned, "1000", asOf),
			coverage.TierTranscribed:   tierReport(coverage.TierTranscribed, "10", asOf),
		}},
		// Rounded down like the contract: 9999.9 bps is 9999.
		{SAC: "CD", Code: "DDD", Supply: supply("100000"), Reports: map[uint32]coverage.Report{
			coverage.TierIssuerSigned: tierReport(coverage.TierIssuerSigned, "99999", asOf),
		}},
		{SAC: "CA", Code: "AAA", Supply: supply("1000"), Reports: map[uint32]coverage.Report{
			coverage.TierTranscribed: tierReport(coverage.TierTranscribed, "100", asOf),
		}},
		// Nothing owed, no report, no supply: no figure, no shortfall.
		{SAC: "CE", Supply: supply("0"), Reports: map[uint32]coverage.Report{
			coverage.TierTranscribed: tierReport(coverage.TierTranscribed, "0", asOf),
		}},
		{SAC: "CF", Supply: supply("1000"), Reports: map[uint32]coverage.Report{}},
		{SAC: "CG", Reports: map[uint32]coverage.Report{coverage.TierTranscribed: tierReport(coverage.TierTranscribed, "1", asOf)}},
	}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
	w := newAnomalyEmail(st, &fakeSender{}, c)
	w.ItemLimit = 2
	s, err := w.Collect(context.Background(), c.t.Add(-24*time.Hour), c.t)
	if err != nil {
		t.Fatal(err)
	}
	if s.ShortfallsTotal != 3 || len(s.Shortfalls) != 2 {
		t.Fatalf("total %d, listed %d", s.ShortfallsTotal, len(s.Shortfalls))
	}
	if s.Shortfalls[0].SAC != "CA" || s.Shortfalls[0].Bps != 1000 ||
		s.Shortfalls[1].SAC != "CB" || s.Shortfalls[1].Bps != 9500 || s.Shortfalls[1].Tier != coverage.TierTranscribed {
		t.Fatalf("shortfalls %+v", s.Shortfalls)
	}

	w.ItemLimit = 10
	s, _ = w.Collect(context.Background(), c.t.Add(-24*time.Hour), c.t)
	if s.ShortfallsTotal != 3 || s.Shortfalls[2].SAC != "CD" || s.Shortfalls[2].Bps != 9999 {
		t.Fatalf("shortfalls %+v", s.Shortfalls)
	}
	text := RenderAnomalyText(s)
	if !strings.Contains(text, "Coverage below 100.00% (3)") || !strings.Contains(text, "BBB (CB): 95.00% covered (0.000095 reserves for 0.0001 supply), transcribed report") {
		t.Errorf("text %q", text)
	}
}

func TestCollectHidesWebhookURLsAndHonoursDisabledChecks(t *testing.T) {
	st := newFakeAnomalyStore()
	st.deadLetters = []store.DeadLetters{
		{WebhookID: 4, URL: "https://hooks.example.com/services/T0/B0/secret-token?key=abc", Count: 3, LastError: "HTTP 500"},
		{WebhookID: 5, URL: "::not a url", Count: 1},
	}
	st.drops = []store.SupplyDrop{{SAC: "CA"}}
	st.inputs = []store.CoverageInput{{SAC: "CA", Supply: &coverage.Supply{Amount: big.NewInt(10)},
		Reports: map[uint32]coverage.Report{1: tierReport(1, "1", time.Now())}}}
	c := &anomalyClock{t: time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)}
	w := newAnomalyEmail(st, &fakeSender{}, c)
	w.SupplyDropBps, w.CoverageMinBps, w.StaleSupplyAfter = 0, 0, 0
	st.stale = []store.StaleSupply{{SAC: "CZ"}}
	s, err := w.Collect(context.Background(), c.t.Add(-24*time.Hour), c.t)
	if err != nil {
		t.Fatal(err)
	}
	if s.SupplyDropsTotal != 0 || s.ShortfallsTotal != 0 || s.StaleSuppliesTotal != 0 {
		t.Errorf("disabled checks ran: %+v", s)
	}
	if s.DeadLetters[0].URL != "hooks.example.com" || s.DeadLetters[1].URL != "(unparsable URL)" {
		t.Errorf("urls %q %q", s.DeadLetters[0].URL, s.DeadLetters[1].URL)
	}
	for _, body := range []string{RenderAnomalyText(s), mustRender(RenderAnomalyHTML(s))} {
		if strings.Contains(body, "secret-token") || strings.Contains(body, "key=abc") {
			t.Fatal("summary leaks the webhook URL")
		}
	}
}

func mustRender(s string, err error) string {
	if err != nil {
		panic(err)
	}
	return s
}

func TestRenderListsEverySectionAndEscapesHTML(t *testing.T) {
	at := time.Date(2026, 12, 16, 20, 15, 0, 0, time.UTC)
	reason := "<script>alert(1)</script>"
	successor := "CNEW"
	ledger := uint32(77)
	s := AnomalySummary{
		Start:            at.Add(-12 * time.Hour),
		End:              at.Add(12 * time.Hour),
		SupplyDropBps:    2000,
		CoverageMinBps:   10_000,
		StaleSupplyAfter: 48 * time.Hour,
		SupplyDrops: []store.SupplyDrop{{SAC: "CA", Code: "PUSD", Previous: bigAmount("20000000000"), Current: bigAmount("15000000000"),
			DropBps: 2500, AtLedger: 100, PostedAt: at, TxHash: "aa"}},
		SupplyDropsTotal: 4,
		StaleSupplies: []store.StaleSupply{
			{SAC: "CS", Code: "OLD", LastPostedAt: &at, LastLedger: &ledger},
			{SAC: "CT"},
		},
		StaleSuppliesTotal: 2,
		DocChecks: []store.DocCheckFailure{{SAC: "CA", Code: "PUSD", Tier: coverage.TierAuditorSigned, Reporter: "GREP",
			DocURI: "https://docs.example/r.pdf", Result: "mismatch", PostedAt: at}},
		DocChecksTotal: 1,
		Disputes: []store.OpenedDispute{{SAC: "CA", Code: "PUSD", Reporter: "GREP", Disputer: "GWATCH", ReportAsOf: at,
			OpenedAt: at, HoldUntilLedger: 500, Status: "open"}},
		DisputesTotal:    1,
		Freezes:          []store.FrozenAsset{{SAC: "CF", Code: "FRZ", FrozenLedger: 90, FrozenAt: at, Reason: &reason, Successor: &successor}},
		FreezesTotal:     1,
		DeadLetters:      []store.DeadLetters{{WebhookID: 4, URL: "hooks.example.com", Count: 3, LastFailedAt: at, LastError: "HTTP\n500"}},
		DeadLettersTotal: 1,
	}
	if got := AnomalySubject("", s); got != "10 anomalies in the 24h to 2026-12-17 08:15 UTC" {
		t.Errorf("subject %q", got)
	}
	text := RenderAnomalyText(s)
	for _, want := range []string{
		"2026-12-16 08:15 UTC to 2026-12-17 08:15 UTC",
		"Supply drops of 20.00% or more (4)",
		"PUSD (CA): supply fell 25.00%, from 2000 to 1500 at ledger 100 (2026-12-16 20:15 UTC, tx aa)",
		"… and 3 more",
		"Supply not posted for 2 days (2)",
		"OLD (CS): last supply snapshot posted 2026-12-16 20:15 UTC (ledger 77)",
		"CT: no supply snapshot has been posted",
		"auditor_signed report by GREP, document mismatch: https://docs.example/r.pdf",
		"disputed by GWATCH (open, opened 2026-12-16 20:15 UTC), held until ledger 500",
		"FRZ (CF): frozen at ledger 90 (2026-12-16 20:15 UTC): <script>alert(1)</script>, successor CNEW",
		"webhook 4 (hooks.example.com): 3 deliveries dead-lettered, last at 2026-12-16 20:15 UTC: HTTP 500",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("text is missing %q\n%s", want, text)
		}
	}
	html, err := RenderAnomalyHTML(s)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(html, "<script>") || !strings.Contains(html, "&lt;script&gt;") {
		t.Error("HTML does not escape event data")
	}
	if !strings.Contains(html, "<em>… and 3 more</em>") || !strings.Contains(html, "<h3 style=\"margin-bottom: 4px;\">Assets frozen (1)</h3>") {
		t.Errorf("html %s", html)
	}
}

func TestFormatStroops(t *testing.T) {
	cases := map[string]string{
		"0":           "0",
		"1":           "0.0000001",
		"10000000":    "1",
		"12345000000": "1234.5",
		"-25000000":   "-2.5",
		"170141183460469231731687303715884105727": "17014118346046923173168730371588.4105727",
	}
	for in, want := range cases {
		if got := formatStroops(bigAmount(in)); got != want {
			t.Errorf("formatStroops(%s) = %q, want %q", in, got, want)
		}
	}
	if formatStroops(nil) != "-" {
		t.Error("nil amount")
	}
	if formatBps(9999) != "99.99%" || formatBps(5) != "0.05%" || formatBps(10_000) != "100.00%" {
		t.Error("formatBps")
	}
	if formatAge(24*time.Hour) != "24 hours" || formatAge(36*time.Hour) != "36h0m0s" {
		t.Error("formatAge")
	}
}
