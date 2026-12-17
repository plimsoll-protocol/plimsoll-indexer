package store

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// assetEventMeta is the metadata of the n-th event in a ledger. Ids are
// zero-padded the way RPC pads them, so id order is chain order.
func assetEventMeta(ledger uint32, n int) soroban.Meta {
	return soroban.Meta{
		ID:       fmt.Sprintf("%019d-%010d", uint64(ledger)<<32, n),
		Ledger:   ledger,
		ClosedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(ledger) * 5 * time.Second),
		TxHash:   fmt.Sprintf("tx%d-%d", ledger, n),
	}
}

// applyAssetEvents applies each event in its own transaction through
// applyEvent, the path ingestion and replay use, and reports which were new.
func applyAssetEvents(t *testing.T, s *Store, events ...any) []bool {
	t.Helper()
	ctx := context.Background()
	out := make([]bool, 0, len(events))
	for _, ev := range events {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		isNew, err := applyEvent(ctx, tx, ev)
		if err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("apply %T: %v", ev, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		out = append(out, isNew)
	}
	return out
}

func listAsset(t *testing.T, s *Store, sac, code string, listedAt time.Time) {
	t.Helper()
	_, err := s.pool.Exec(context.Background(), `
		INSERT INTO assets (sac, code, issuer, listed_ledger, listed_at, event_id)
		VALUES ($1, $2, $3, 1, $4, $5)`, sac, code, "G"+code+"ISSUER", listedAt, "listed-"+sac)
	if err != nil {
		t.Fatalf("list %s: %v", sac, err)
	}
}

func aliasEvent(old, successor string, ledger uint32, n int) soroban.AssetAliased {
	return soroban.AssetAliased{Meta: assetEventMeta(ledger, n), Old: old, New: successor}
}

func strPtr(s string) *string { return &s }

func TestAssetAliasFollowsTheNewestEvent(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	first := aliasEvent("CA", "CB", 10, 1)
	newer := aliasEvent("CA", "CC", 20, 1)

	got := applyAssetEvents(t, s, first, first, newer, first)
	if want := []bool{true, false, true, false}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("new = %v, want %v (re-ingested and older events must not apply)", got, want)
	}
	succ, err := s.Succession(ctx, "CA", 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(succ.Links) != 1 || succ.Links[0].Successor != "CC" || succ.Links[0].Ledger != 20 || succ.Links[0].TxHash != "tx20-1" {
		t.Fatalf("links %+v", succ.Links)
	}

	// A replay after a decoder fix re-applies the same event with corrected
	// data.
	corrected := newer
	corrected.New = "CD"
	if got := applyAssetEvents(t, s, corrected); !got[0] {
		t.Fatal("a corrected replay of the same event did not apply")
	}
	succ, _ = s.Succession(ctx, "CA", 16)
	if succ.Links[0].Successor != "CD" {
		t.Fatalf("links %+v", succ.Links)
	}
}

func TestSuccessionFollowsTheChain(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	listAsset(t, s, "CA", "OLD", at)
	listAsset(t, s, "CB", "MID", at)
	listAsset(t, s, "CC", "NEW", at)
	applyAssetEvents(t, s,
		aliasEvent("CA", "CB", 10, 1),
		aliasEvent("CB", "CC", 11, 1),
		aliasEvent("CX", "CB", 12, 1), // an unlisted predecessor
		soroban.AssetFrozen{Meta: assetEventMeta(13, 1), SAC: "CA"},
	)

	succ, err := s.Succession(ctx, "CA", 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(succ.Links) != 2 || succ.Links[0].SAC != "CA" || succ.Links[0].Successor != "CB" ||
		succ.Links[1].SAC != "CB" || succ.Links[1].Successor != "CC" {
		t.Fatalf("links %+v", succ.Links)
	}
	if succ.Cycle || succ.Truncated || len(succ.Predecessors) != 0 {
		t.Fatalf("succession %+v", succ)
	}
	if a := succ.Assets["CA"]; !a.Listed || !a.Frozen || a.Code != "OLD" || a.Issuer != "GOLDISSUER" {
		t.Errorf("CA %+v", a)
	}
	if a := succ.Assets["CC"]; !a.Listed || a.Frozen || a.Code != "NEW" {
		t.Errorf("CC %+v", a)
	}
	if !succ.Links[0].At.Equal(assetEventMeta(10, 1).ClosedAt) || succ.Links[0].At.Location() != time.UTC {
		t.Errorf("aliased_at %v", succ.Links[0].At)
	}

	mid, err := s.Succession(ctx, "CB", 16)
	if err != nil {
		t.Fatal(err)
	}
	// Newest predecessor first.
	if len(mid.Predecessors) != 2 || mid.Predecessors[0].SAC != "CX" || mid.Predecessors[1].SAC != "CA" {
		t.Fatalf("predecessors %+v", mid.Predecessors)
	}
	if a := mid.Assets["CX"]; a.Listed || a.Code != "" {
		t.Errorf("unlisted predecessor %+v", a)
	}

	end, err := s.Succession(ctx, "CC", 16)
	if err != nil {
		t.Fatal(err)
	}
	if len(end.Links) != 0 || len(end.Predecessors) != 1 || end.Predecessors[0].SAC != "CB" {
		t.Fatalf("end of chain %+v", end)
	}
}

func TestSuccessionStopsAtCyclesAndTheHopLimit(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	applyAssetEvents(t, s,
		aliasEvent("CA", "CB", 10, 1),
		aliasEvent("CB", "CC", 10, 2),
		aliasEvent("CC", "CA", 10, 3),
		aliasEvent("C1", "C2", 11, 1),
		aliasEvent("C2", "C3", 11, 2),
		aliasEvent("C3", "C4", 11, 3),
	)

	loop, err := s.Succession(ctx, "CB", 16)
	if err != nil {
		t.Fatal(err)
	}
	if !loop.Cycle || loop.Truncated || len(loop.Links) != 3 || loop.Links[2].Successor != "CB" {
		t.Fatalf("cycle %+v", loop)
	}

	cut, err := s.Succession(ctx, "C1", 2)
	if err != nil {
		t.Fatal(err)
	}
	if !cut.Truncated || cut.Cycle || len(cut.Links) != 2 || cut.Links[1].Successor != "C3" {
		t.Fatalf("truncated %+v", cut)
	}
	whole, err := s.Succession(ctx, "C1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if whole.Truncated || len(whole.Links) != 3 || whole.Links[2].Successor != "C4" {
		t.Fatalf("exact limit %+v", whole)
	}
	// A loop longer than the limit reads as truncated, not as a cycle.
	if short, _ := s.Succession(ctx, "CA", 2); !short.Truncated || short.Cycle {
		t.Fatalf("short look at a loop %+v", short)
	}
}

func tagsEvent(sac string, ledger uint32, tags ...string) soroban.AssetTagsUpdated {
	if tags == nil {
		tags = []string{}
	}
	return soroban.AssetTagsUpdated{Meta: assetEventMeta(ledger, 1), SAC: sac, Tags: tags}
}

func TestAssetTagIndex(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	listAsset(t, s, "CA", "USDX", at)
	listAsset(t, s, "CB", "EURX", at)
	listAsset(t, s, "CC", "GOLD", at)
	applyAssetEvents(t, s,
		tagsEvent("CA", 10, "stablecoin", "usd"),
		tagsEvent("CB", 11, "fiat_backed", "stablecoin"),
		tagsEvent("CC", 12, "commodity"),
		tagsEvent("CZ", 13, "stablecoin"), // not listed with the indexer
	)

	counts, err := s.TagCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range counts {
		got = append(got, fmt.Sprintf("%s=%d", c.Tag, c.Assets))
	}
	if strings.Join(got, ",") != "stablecoin=3,commodity=1,fiat_backed=1,usd=1" {
		t.Fatalf("counts %v", got)
	}

	page, total, err := s.AssetsByTag(ctx, "stablecoin", 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	// Unlisted assets sort first (no code), then by code.
	if total != 3 || len(page) != 2 || page[0].SAC != "CZ" || page[0].Listed || page[1].Code != "EURX" {
		t.Fatalf("page 1 total=%d %+v", total, page)
	}
	if strings.Join(page[1].Tags, ",") != "fiat_backed,stablecoin" || page[1].UpdatedLedger != 11 ||
		page[1].UpdatedAt.Location() != time.UTC {
		t.Errorf("tagged asset %+v", page[1])
	}
	page, total, _ = s.AssetsByTag(ctx, "stablecoin", 2, 2)
	if total != 3 || len(page) != 1 || page[0].Code != "USDX" {
		t.Fatalf("page 2 total=%d %+v", total, page)
	}
	if page, total, _ = s.AssetsByTag(ctx, "Stablecoin", 10, 0); total != 0 || len(page) != 0 || page == nil {
		t.Fatalf("tags are case-sensitive: total=%d %#v", total, page)
	}

	// A newer event replaces the set; clearing it removes the asset from
	// every tag; an older event replayed later is ignored.
	applyAssetEvents(t, s, tagsEvent("CA", 20), tagsEvent("CA", 10, "stablecoin", "usd"))
	tags, err := s.AssetTags(ctx, "CA")
	if err != nil {
		t.Fatal(err)
	}
	if tags == nil || len(tags) != 0 {
		t.Fatalf("CA tags %#v", tags)
	}
	if _, total, _ = s.AssetsByTag(ctx, "usd", 10, 0); total != 0 {
		t.Fatalf("usd still has %d assets", total)
	}
	if tags, _ = s.AssetTags(ctx, "CB"); strings.Join(tags, ",") != "fiat_backed,stablecoin" {
		t.Fatalf("CB tags %v", tags)
	}
	if tags, err = s.AssetTags(ctx, "CNEVER"); err != nil || tags == nil || len(tags) != 0 {
		t.Fatalf("untagged asset %#v %v", tags, err)
	}
}

func TestAssetFreezeLifecycle(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	listAsset(t, s, "CA", "OLD", at)
	listAsset(t, s, "CB", "NEW", at)

	freeze := soroban.AssetFrozen{Meta: assetEventMeta(10, 1), SAC: "CA", Reason: strPtr("migrating"), By: strPtr("GADMIN")}
	again := soroban.AssetFrozen{Meta: assetEventMeta(12, 1), SAC: "CA", Reason: strPtr("migrated to NEW")}
	news := applyAssetEvents(t, s, freeze, freeze, again, aliasEvent("CA", "CB", 13, 1))
	if fmt.Sprint(news) != "[true false true true]" {
		t.Fatalf("new = %v", news)
	}

	list, total, err := s.FrozenAssets(ctx, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(list) != 1 {
		t.Fatalf("total=%d %+v", total, list)
	}
	f := list[0]
	// The second freeze updates the reason but keeps when the freeze began.
	if f.SAC != "CA" || f.Code != "OLD" || !f.Listed || f.FrozenLedger != 10 || f.TxHash != "tx10-1" ||
		!f.FrozenAt.Equal(assetEventMeta(10, 1).ClosedAt) || f.FrozenAt.Location() != time.UTC {
		t.Errorf("frozen %+v", f)
	}
	if f.Reason == nil || *f.Reason != "migrated to NEW" || f.FrozenBy != nil {
		t.Errorf("reason %v by %v", f.Reason, f.FrozenBy)
	}
	if f.Successor == nil || *f.Successor != "CB" {
		t.Errorf("successor %v", f.Successor)
	}

	// Unfreezing ends it; the older freeze replayed afterwards does not
	// bring it back.
	applyAssetEvents(t, s, soroban.AssetUnfrozen{Meta: assetEventMeta(15, 1), SAC: "CA"}, freeze)
	if list, total, _ = s.FrozenAssets(ctx, 10, 0); total != 0 || len(list) != 0 || list == nil {
		t.Fatalf("after unfreeze total=%d %#v", total, list)
	}

	// A fresh freeze starts a new period.
	applyAssetEvents(t, s, soroban.AssetFrozen{Meta: assetEventMeta(20, 1), SAC: "CA"})
	list, _, _ = s.FrozenAssets(ctx, 10, 0)
	if len(list) != 1 || list[0].FrozenLedger != 20 || list[0].Reason != nil {
		t.Fatalf("refrozen %+v", list)
	}

	// Unfreezing an asset that was never frozen records it as not frozen.
	applyAssetEvents(t, s, soroban.AssetUnfrozen{Meta: assetEventMeta(21, 1), SAC: "CB"})
	if _, total, _ = s.FrozenAssets(ctx, 10, 0); total != 1 {
		t.Fatalf("total %d", total)
	}
}

func TestFrozenAssetsPagesNewestFirst(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	for i, sac := range []string{"CA", "CB", "CC", "CD"} {
		applyAssetEvents(t, s, soroban.AssetFrozen{Meta: assetEventMeta(uint32(10+i), 1), SAC: sac})
	}
	page, total, err := s.FrozenAssets(ctx, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	if total != 4 || len(page) != 3 || page[0].SAC != "CD" || page[2].SAC != "CB" || page[0].Listed {
		t.Fatalf("page 1 total=%d %+v", total, page)
	}
	page, _, _ = s.FrozenAssets(ctx, 3, 3)
	if len(page) != 1 || page[0].SAC != "CA" {
		t.Fatalf("page 2 %+v", page)
	}
}

func TestApplyAssetEventRejectsOtherEvents(t *testing.T) {
	s, _ := openStore(t)
	ctx := context.Background()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := applyAssetEvent(ctx, tx, soroban.ReporterRevoked{}); err == nil {
		t.Fatal("expected an error for a non-asset event")
	}
}
