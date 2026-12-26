package store

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// reorgHistory builds contract events with real ids and XDR, so a rollback can
// decode them again.
type reorgHistory struct {
	t      *testing.T
	events []protocol.EventInfo
}

func reorgClosedAt(ledger uint32) time.Time {
	return time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(ledger) * 5 * time.Second)
}

func (h *reorgHistory) add(ledger uint32, name string, subject xdr.ScVal, value xdr.ScVal, extra ...xdr.ScVal) {
	h.t.Helper()
	topics := []string{rawXDR(h.t, rawSym(name)), rawXDR(h.t, subject)}
	for _, e := range extra {
		topics = append(topics, rawXDR(h.t, e))
	}
	h.events = append(h.events, protocol.EventInfo{
		EventType:       protocol.EventTypeContract,
		ID:              eventID(ledger, uint32(len(h.events)+1)),
		Ledger:          int32(ledger),
		LedgerClosedAt:  reorgClosedAt(ledger).Format(time.RFC3339),
		ContractID:      rawTestLedgerID,
		TransactionHash: fmt.Sprintf("%064d", len(h.events)),
		TopicXDR:        topics,
		ValueXDR:        rawXDR(h.t, value),
	})
}

// upTo returns the events at or before ledger.
func (h *reorgHistory) upTo(ledger int32) []protocol.EventInfo {
	var out []protocol.EventInfo
	for _, e := range h.events {
		if e.Ledger <= ledger {
			out = append(out, e)
		}
	}
	return out
}

const (
	reorgNewcomer = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	reorgOtherSAC = "CCZCBR7MGSW5LGIEUQR5TU5Z7JQWBDEESB3RGPTRPMCBUMOISRPY7GOB"
)

// reorgEvents has every kind of event the indexer stores both before and after
// ledger 100, with the later ones overwriting what the earlier ones wrote.
func reorgEvents(t *testing.T) *reorgHistory {
	ok := rawOK(t)
	h := &reorgHistory{t: t}
	sac, other := ok(soroban.AddressVal(rawTestSAC)), ok(soroban.AddressVal(reorgOtherSAC))
	account, newcomer := ok(soroban.AddressVal(rawTestAccount)), ok(soroban.AddressVal(reorgNewcomer))
	hash := func(b string) xdr.ScVal { return ok(soroban.BytesN32Val(strings.Repeat(b, 32))) }
	i128 := func(n int64) xdr.ScVal { return ok(soroban.I128Val(big.NewInt(n))) }
	members := func(vs ...xdr.ScVal) xdr.ScVal {
		vec := xdr.ScVec(vs)
		p := &vec
		return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &p}
	}
	supply := func(ledger uint32, amount int64, b string) {
		h.add(ledger, soroban.EventSupplyPosted, sac, rawMap("amount", i128(amount), "breakdown_hash", hash(b),
			"ledger", soroban.U32Val(ledger-1), "poster", account))
	}
	report := func(ledger uint32, asOf uint64) {
		h.add(ledger, soroban.EventReservePosted, sac, rawMap("amount", i128(50), "as_of", rawU64(asOf),
			"doc_hash", hash("dd"), "doc_uri", rawStr("https://example.com/r.pdf"), "reporter", account), soroban.U32Val(2))
	}
	bond := func(ledger uint32, name string, amount int64) {
		h.add(ledger, name, sac, rawMap("amount", i128(amount), "disputer", newcomer), rawU64(1_795_000_000))
	}
	tags := func(ledger uint32, tag string) {
		h.add(ledger, soroban.EventAssetTagsUpdated, sac, rawMap("tags", members(rawSym(tag))))
	}
	group := rawSym("stables")

	h.add(10, soroban.EventAssetListed, sac, rawMap("code", rawStr("PUSD"), "issuer", account))
	h.add(11, soroban.EventReporterSet, account, rawMap("name", rawStr("Acme"), "role", soroban.U32Val(3)))
	h.add(12, soroban.EventStakeChanged, account, rawMap("new_stake", i128(500), "old_stake", i128(0)))
	h.add(13, soroban.EventAssetGroupSet, group, rawMap("members", members(sac), "min_coverage_bps", soroban.U32Val(9000)))
	h.add(14, soroban.EventUpgradeProposed, hash("aa"), rawMap("executable_at_ledger", soroban.U32Val(105)))
	supply(20, 100, "b1")
	report(21, 1_795_000_000)
	h.add(30, soroban.EventReportDisputed, sac, rawMap("disputer", newcomer, "hold_until_ledger", soroban.U32Val(500)), rawU64(1_795_000_000))
	bond(31, soroban.EventBondLocked, 70)
	h.add(32, soroban.EventAssetAliased, sac, xdr.ScVal{Type: xdr.ScValTypeScvVoid}, newcomer)
	tags(33, "fiat")
	h.add(34, soroban.EventAssetFrozen, sac, rawMap("reason", rawStr("audit")))

	h.add(101, soroban.EventAssetListed, other, rawMap("code", rawStr("GONE"), "issuer", account))
	supply(102, 999, "b2")
	report(103, 1_795_900_000)
	h.add(104, soroban.EventDisputeResolved, sac, xdr.ScVal{Type: xdr.ScValTypeScvVoid}, rawU64(1_795_000_000))
	h.add(105, soroban.EventStakeChanged, account, rawMap("new_stake", i128(1), "old_stake", i128(500)))
	h.add(106, soroban.EventReporterRevoked, account, xdr.ScVal{Type: xdr.ScValTypeScvVoid})
	h.add(107, soroban.EventReporterSet, newcomer, rawMap("name", rawStr("Never"), "role", soroban.U32Val(2)))
	h.add(108, soroban.EventAssetGroupSet, group, rawMap("members", members(sac, other), "min_coverage_bps", soroban.U32Val(1)))
	h.add(109, soroban.EventGroupCoverageUpdated, group, rawMap("coverage_bps", soroban.U32Val(5), "covered", scBool(false)))
	h.add(110, soroban.EventUpgradeExecuted, hash("aa"), rawMap())
	bond(111, soroban.EventBondReleased, 70)
	bond(112, soroban.EventBondLocked, 80)
	h.add(113, soroban.EventAssetAliased, sac, xdr.ScVal{Type: xdr.ScValTypeScvVoid}, other)
	tags(114, "gone")
	// Freezing again keeps frozen_ledger, so only the event id shows it.
	h.add(115, soroban.EventAssetFrozen, sac, rawMap("reason", rawStr("later")))
	return h
}

func scBool(b bool) xdr.ScVal { return xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &b} }

// indexedState is every table ingestion writes, without the columns that hold
// when a row was written rather than what it says.
func indexedState(t *testing.T, url string) map[string][]string {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	out := map[string][]string{}
	for table, drop := range map[string]string{
		"raw_events": "", "raw_event_payloads": "", "processed_events": "processed_at", "assets": "", "supply_snapshots": "", "reserve_reports": "", "reporters": "",
		"reporter_stakes": "", "asset_groups": "", "asset_group_members": "", "asset_group_coverage": "",
		"disputes": "id", "dispute_bonds": "id", "asset_aliases": "", "asset_tags": "", "asset_freezes": "",
		"surplus_distributions": "", "time_locked_actions": "", "contract_code_epochs": "observed_at",
		"asset_diversity": "computed_at", "latest_coverage": "",
	} {
		rows, err := conn.Query(ctx, `SELECT (to_jsonb(t) - $1::text)::text FROM `+table+` t ORDER BY 1`, drop)
		if err != nil {
			t.Fatal(err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("%s: %v", table, err)
		}
		out[table] = lines
	}
	return out
}

func ingestPage(t *testing.T, s *Store, cursorLedger uint32, page []protocol.EventInfo) {
	t.Helper()
	raw, events := rawSplit(t, page)
	if err := s.ApplyEvents(context.Background(), LegacyIngestCursorName, endOfLedger(cursorLedger), cursorLedger, raw, events); err != nil {
		t.Fatal(err)
	}
}

func saveCheckpoints(t *testing.T, s *Store, ledgers ...uint32) {
	t.Helper()
	for _, l := range ledgers {
		if err := s.SaveLedgerCheckpoint(context.Background(),
			LedgerCheckpoint{Ledger: l, Hash: fmt.Sprintf("old-%d", l), ClosedAt: reorgClosedAt(l)}, 1000); err != nil {
			t.Fatal(err)
		}
	}
}

func testReorg() Reorg {
	return Reorg{
		Ancestor:   LedgerCheckpoint{Ledger: 100, Hash: "old-100", ClosedAt: reorgClosedAt(100)},
		Checkpoint: LedgerCheckpoint{Ledger: 120, Hash: "old-120", ClosedAt: reorgClosedAt(120)},
		NewHash:    "new-120",
	}
}

// The claim a rollback makes is that the database is as if the undone ledgers
// had never been read, so it is compared with one that never read them.
func TestRollbackLeavesWhatNeverSeeingThoseLedgersWould(t *testing.T) {
	ctx := context.Background()
	h := reorgEvents(t)

	clean, cleanURL := openStore(t)
	ingestPage(t, clean, 100, h.upTo(100))
	want := indexedState(t, cleanURL)

	s, url := openStore(t)
	ingestPage(t, s, 100, h.upTo(100))
	saveCheckpoints(t, s, 50, 100)
	ingestPage(t, s, 120, h.events)
	saveCheckpoints(t, s, 120)
	after := indexedState(t, url)
	for table, rows := range want {
		if slices.Equal(rows, after[table]) {
			t.Errorf("the undone events do not change %s, so this test does not cover it", table)
		}
	}

	res, err := s.RollbackReorg(ctx, testReorg())
	if err != nil {
		t.Fatal(err)
	}
	if res != (RollbackResult{RawEvents: 15, Assets: 1, SupplySnapshots: 1, ReserveReports: 1}) {
		t.Errorf("result = %+v", res)
	}
	got := indexedState(t, url)
	for table, rows := range want {
		if !slices.Equal(rows, got[table]) {
			// A reporter the old chain introduced stays, inactive.
			if table == "reporters" && len(got[table]) == 2 &&
				slices.Contains(got[table], rows[0]) {
				continue
			}
			t.Errorf("%s after the rollback:\n  %s\nwant:\n  %s", table,
				strings.Join(got[table], "\n  "), strings.Join(rows, "\n  "))
		}
	}
	if n := countWhere(t, url, `SELECT count(*) FROM reporters WHERE address = $1 AND NOT active AND deleted_at IS NOT NULL`, reorgNewcomer); n != 1 {
		t.Error("the reporter only the old chain registered is still active")
	}

	p, err := s.Progress(ctx, LegacyIngestCursorName)
	if err != nil {
		t.Fatal(err)
	}
	if p.Cursor != endOfLedger(100) || p.ScannedLedger != 100 || p.EventLedger != 34 || !p.EventAt.Equal(reorgClosedAt(34)) {
		t.Errorf("progress = %+v", p)
	}
	cps, err := s.LedgerCheckpoints(ctx)
	if err != nil || len(cps) != 2 || cps[0].Ledger != 100 {
		t.Errorf("checkpoints = %+v, %v", cps, err)
	}
	if n := countWhere(t, url, `SELECT count(*) FROM chain_reorgs WHERE ancestor_ledger = 100 AND checkpoint_ledger = 120
		AND old_hash = 'old-120' AND new_hash = 'new-120' AND raw_events = 15`); n != 1 {
		t.Error("the rollback was not recorded")
	}

	// The replacement ledgers can now be read: here, the same events again.
	ingestPage(t, s, 120, h.events)
	reread := indexedState(t, url)
	for table, rows := range after {
		if !slices.Equal(rows, reread[table]) {
			t.Errorf("%s differs after reading the ledgers again", table)
		}
	}
}

// A snapshot is stored as the difference from the one before it, and one posted
// later can sort earlier, so a rollback can delete from the middle.
func TestRollbackKeepsTheAmountsOfOtherSnapshots(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	saveCheckpoints(t, s, 100, 120)
	post := func(posted, at uint32, amount int64) {
		t.Helper()
		ev := soroban.SupplyPosted{Meta: soroban.Meta{ID: eventID(posted, 1), Ledger: posted, ClosedAt: reorgClosedAt(posted)},
			SAC: rawTestSAC, Amount: big.NewInt(amount), AtLedger: at, BreakdownHash: fmt.Sprint("h", posted), Poster: rawTestAccount}
		if err := s.ApplyEvents(ctx, LegacyIngestCursorName, endOfLedger(posted), posted, nil, []any{ev}); err != nil {
			t.Fatal(err)
		}
	}
	post(20, 10, 100)
	post(40, 30, 175)
	post(110, 5, 9)
	post(111, 20, 4)
	if _, err := s.RollbackReorg(ctx, testReorg()); err != nil {
		t.Fatal(err)
	}
	history, err := s.SupplyHistory(ctx, rawTestSAC, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(history) != 2 || history[0].Amount.Int64() != 175 || history[1].Amount.Int64() != 100 {
		t.Errorf("history = %+v", history)
	}
	if n := countWhere(t, url, `SELECT count(*) FROM supply_snapshots WHERE is_checkpoint`); n != 1 {
		t.Errorf("%d checkpoints, want 1", n)
	}
}

func TestRollbackWithEventsThatCouldNotBeDecoded(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	saveCheckpoints(t, s, 100, 120)
	h := reorgEvents(t)
	ingestPage(t, s, 120, h.events)
	// Tags must be a vec: ingestion keeps the event raw and dead-letters it.
	bad := &reorgHistory{t: t}
	for _, ledger := range []uint32{40, 118} {
		sac, err := soroban.AddressVal(rawTestSAC)
		if err != nil {
			t.Fatal(err)
		}
		bad.add(ledger, soroban.EventAssetTagsUpdated, sac, rawMap("tags", soroban.U32Val(1)))
	}
	for _, e := range bad.events {
		_, decodeErr := soroban.Decode(e)
		if decodeErr == nil {
			t.Fatal("the event decodes, so this test does not cover anything")
		}
		if err := s.ApplyEvents(ctx, LegacyIngestCursorName, endOfLedger(120), 120,
			[]soroban.RawEvent{soroban.NewRawEvent(e)}, []any{soroban.NewFailedEvent(e, decodeErr)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.RollbackReorg(ctx, testReorg()); err != nil {
		t.Fatal(err)
	}
	for i, want := range []bool{true, false} {
		if _, ok, err := s.GetEventDLQ(ctx, bad.events[i].ID); err != nil || ok != want {
			t.Errorf("event of ledger %d in the queue: %v, %v; want %v", bad.events[i].Ledger, ok, err, want)
		}
	}
	if n := countWhere(t, url, `SELECT count(*) FROM asset_tags WHERE tags = '{fiat}'`); n != 1 {
		t.Error("the tags from before the ancestor were not restored")
	}
}

func countWhere(t *testing.T, url, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := testPool(t, url).QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRollbackOfRowsWithoutEvents(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	ingestPage(t, s, 100, reorgEvents(t).upTo(10))
	saveCheckpoints(t, s, 100, 120)

	// Recovered from contract state, one before the ancestor and one after.
	for _, l := range []uint32{90, 115} {
		if _, err := s.SaveChainReport(ctx, rawTestSAC, coverage.Report{Tier: 2, Amount: big.NewInt(int64(l)),
			AsOf: reorgClosedAt(l), PostedAt: reorgClosedAt(l), Reporter: rawTestAccount}); err != nil {
			t.Fatal(err)
		}
		execSQL(t, url, fmt.Sprintf(`INSERT INTO breakdowns (hash, sac, body) VALUES ('h%d', '%s', '{}')`, l, rawTestSAC))
		if _, err := s.SaveChainSupply(ctx, rawTestSAC, coverage.Supply{Amount: big.NewInt(1), Ledger: l,
			PostedAt: reorgClosedAt(l), BreakdownHash: fmt.Sprintf("h%d", l), Poster: rawTestAccount}); err != nil {
			t.Fatal(err)
		}
	}
	// A reporter whose registration predates raw_events.
	execSQL(t, url, `INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at)
		VALUES ('GOLD', 3, 'Old', true, 110, now())`)

	res, err := s.RollbackReorg(ctx, testReorg())
	if err != nil {
		t.Fatal(err)
	}
	if res.SupplySnapshots != 1 || res.ReserveReports != 1 {
		t.Fatalf("result = %+v", res)
	}
	if n := countWhere(t, url, `SELECT count(*) FROM reserve_reports WHERE amount = 90`); n != 1 {
		t.Error("the report from before the ancestor was deleted")
	}
	if _, err := s.Breakdown(ctx, "h90"); err != nil {
		t.Errorf("breakdown that is still backed: %v", err)
	}
	if _, err := s.Breakdown(ctx, "h115"); !errors.Is(err, ErrNotFound) {
		t.Errorf("breakdown no snapshot backs: %v, want ErrNotFound", err)
	}
	if n := countWhere(t, url, `SELECT count(*) FROM reporters WHERE address = 'GOLD' AND name = 'Old' AND NOT active`); n != 1 {
		t.Error("a reporter with no stored events must stay, inactive, for the reconciler")
	}
	if ok, err := s.SaveChainReporter(ctx, coverage.Reporter{Address: "GOLD", Role: 3, Name: "Old"}); err != nil || !ok {
		t.Errorf("the reconciler could not restore it: %v, %v", ok, err)
	}
}

func TestRollbackNeverMovesACursorForward(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	saveCheckpoints(t, s, 100, 120)
	// Catching up: RPC's latest ledger is 120, but this stream has read to 40.
	if err := s.ApplyEvents(ctx, "behind", endOfLedger(40), 120, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := s.ApplyEvents(ctx, "ahead", endOfLedger(120), 120, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RollbackReorg(ctx, testReorg()); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{"behind": endOfLedger(40), "ahead": endOfLedger(100)} {
		if p, err := s.Progress(ctx, name); err != nil || p.Cursor != want || p.ScannedLedger != 100 {
			t.Errorf("%s: %+v, %v", name, p, err)
		}
	}
}

func TestRollbackIsRefusedOnceTheCheckpointIsGone(t *testing.T) {
	ctx := context.Background()
	s, url := openStore(t)
	ingestPage(t, s, 120, reorgEvents(t).events)
	saveCheckpoints(t, s, 100, 120)
	if _, err := s.RollbackReorg(ctx, testReorg()); err != nil {
		t.Fatal(err)
	}
	ingestPage(t, s, 120, reorgEvents(t).events)
	before := indexedState(t, url)
	if _, err := s.RollbackReorg(ctx, testReorg()); !errors.Is(err, ErrCheckpointChanged) {
		t.Fatalf("second instance: %v, want ErrCheckpointChanged", err)
	}
	for table, rows := range indexedState(t, url) {
		if !slices.Equal(rows, before[table]) {
			t.Errorf("a refused rollback changed %s", table)
		}
	}
}

func TestLedgerCheckpointsArePrunedAndKeepTheirFirstHash(t *testing.T) {
	ctx := context.Background()
	s, _ := openStore(t)
	for _, c := range []LedgerCheckpoint{{Ledger: 10, Hash: "a"}, {Ledger: 50, Hash: "b"}, {Ledger: 50, Hash: "other"}, {Ledger: 70, Hash: "c"}} {
		c.ClosedAt = reorgClosedAt(c.Ledger)
		if err := s.SaveLedgerCheckpoint(ctx, c, 20); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.LedgerCheckpoints(ctx)
	if err != nil || len(got) != 2 || got[0].Hash != "c" || got[1].Hash != "b" {
		t.Fatalf("checkpoints = %+v, %v", got, err)
	}
	if !got[1].ClosedAt.Equal(reorgClosedAt(50)) || got[1].ClosedAt.Location() != time.UTC {
		t.Errorf("closed at %s", got[1].ClosedAt)
	}
	if _, err := s.DeleteEventsFromLedger(ctx, 60); err != nil {
		t.Fatal(err)
	}
	if got, _ = s.LedgerCheckpoints(ctx); len(got) != 1 || got[0].Ledger != 50 {
		t.Fatalf("after reindexing from 60: %+v", got)
	}
}
