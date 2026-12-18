package worker

import (
	"context"
	"errors"
	"testing"

	"github.com/stellar/go-stellar-sdk/xdr"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// multiAssetBreakdowns lists several assets so one tick has more than one post
// to make.
type multiAssetBreakdowns struct {
	*fakeBreakdowns
	assets []coverage.Asset
}

func (f *multiAssetBreakdowns) ListAssets(context.Context) ([]coverage.Asset, error) {
	return f.assets, nil
}

// perAssetHorizon answers with a different total per asset code, so each one
// has its own breakdown and hash.
type perAssetHorizon struct {
	byCode map[string]horizon.Breakdown
}

func (h *perAssetHorizon) Supply(_ context.Context, code, _ string) (horizon.Breakdown, error) {
	b, ok := h.byCode[code]
	if !ok {
		return horizon.Breakdown{}, horizon.ErrAssetNotFound
	}
	return b, nil
}

// batchFake records which functions were invoked and can refuse the batch
// entry point, standing in for a coverage ledger that does not have it.
type batchFake struct {
	*fakeContracts
	rejectMany bool
}

func (f *batchFake) Invoke(ctx context.Context, id, fn string, args []xdr.ScVal) (res soroban.Result, err error) {
	if fn == "post_supply_many" && f.rejectMany {
		f.invoked = append(f.invoked, fn)
		return soroban.Result{}, errors.New("host error: function not found")
	}
	return f.fakeContracts.Invoke(ctx, id, fn, args)
}

// threeAssets is a poster whose store lists three assets, each with its own
// supply, none of them posted on chain yet.
func threeAssets(t *testing.T, c contracts, batch int) (*Poster, *fakeBreakdowns) {
	t.Helper()
	assets := []coverage.Asset{
		{SAC: testSAC, Code: "PUSD", Issuer: "GISSUER"},
		{SAC: testSAC, Code: "PEUR", Issuer: "GISSUER"},
		{SAC: testSAC, Code: "PGBP", Issuer: "GISSUER"},
	}
	hz := &perAssetHorizon{byCode: map[string]horizon.Breakdown{
		"PUSD": testBreakdown("1000000000", 5_469_000),
		"PEUR": testBreakdown("2000000000", 5_469_001),
		"PGBP": testBreakdown("3000000000", 5_469_002),
	}}
	inner := &fakeBreakdowns{have: map[string]bool{}}
	db := &multiAssetBreakdowns{fakeBreakdowns: inner, assets: assets}

	p := newPoster(nil, nil, nil)
	p.Horizon = hz
	p.Invoker = c
	p.Store = db
	p.MaxPostsPerBatch = batch
	return p, inner
}

// With batching on, one transaction carries every snapshot of the tick (#275).
func TestPosterBatchesPostsIntoOneTransaction(t *testing.T) {
	c := &batchFake{fakeContracts: &fakeContracts{supply: xdr.ScVal{Type: xdr.ScValTypeScvVoid}}}
	p, db := threeAssets(t, c, 10)

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(c.invoked) != 1 || c.invoked[0] != "post_supply_many" {
		t.Fatalf("invoked %v, want a single post_supply_many", c.invoked)
	}
	// poster plus one vector of three snapshots.
	args := c.postArgs[0]
	if len(args) != 2 {
		t.Fatalf("post_supply_many took %d args, want poster and a vector", len(args))
	}
	if args[1].Type != xdr.ScValTypeScvVec || args[1].Vec == nil {
		t.Fatalf("second argument is %v, want a vector", args[1].Type)
	}
	if n := len((**args[1].Vec)); n != 3 {
		t.Errorf("batch carried %d snapshots, want 3", n)
	}
	// Every breakdown in the batch is confirmed, because they all landed.
	if len(db.confirmed) != 3 || len(db.saved) != 3 {
		t.Errorf("saved %v and confirmed %v, want all three of each", db.saved, db.confirmed)
	}
}

// The batch is capped, so a large tick is split rather than exceeding what one
// transaction can hold (#275).
func TestPosterSplitsBatchesAtTheCap(t *testing.T) {
	c := &batchFake{fakeContracts: &fakeContracts{supply: xdr.ScVal{Type: xdr.ScValTypeScvVoid}}}
	p, _ := threeAssets(t, c, 2)

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	// Two of three batched, and the remaining one posted on its own rather
	// than in a one-element batch.
	if len(c.invoked) != 2 || c.invoked[0] != "post_supply_many" || c.invoked[1] != "post_supply" {
		t.Fatalf("invoked %v, want a batch of two then a single post", c.invoked)
	}
	if n := len((**c.postArgs[0][1].Vec)); n != 2 {
		t.Errorf("first batch carried %d snapshots, want the cap of 2", n)
	}
}

// A coverage ledger without post_supply_many refuses the batch; the tick still
// posts every snapshot, one transaction at a time (#275).
func TestPosterFallsBackWhenTheBatchEntryPointIsMissing(t *testing.T) {
	c := &batchFake{fakeContracts: &fakeContracts{supply: xdr.ScVal{Type: xdr.ScValTypeScvVoid}}, rejectMany: true}
	p, db := threeAssets(t, c, 10)

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("run returned %v; a refused batch must not fail the tick", err)
	}
	want := []string{"post_supply_many", "post_supply", "post_supply", "post_supply"}
	if len(c.invoked) != len(want) {
		t.Fatalf("invoked %v, want the refused batch then three single posts", c.invoked)
	}
	for i, fn := range want {
		if c.invoked[i] != fn {
			t.Fatalf("invoked %v, want %v", c.invoked, want)
		}
	}
	if len(db.confirmed) != 3 {
		t.Errorf("confirmed %v, want all three posted individually", db.confirmed)
	}
}

// Batching off keeps the pre-#275 behaviour exactly: one transaction each.
func TestPosterPostsIndividuallyWhenBatchingIsOff(t *testing.T) {
	c := &batchFake{fakeContracts: &fakeContracts{supply: xdr.ScVal{Type: xdr.ScValTypeScvVoid}}}
	p, _ := threeAssets(t, c, 0)

	if err := p.Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(c.invoked) != 3 {
		t.Fatalf("invoked %v, want one post per asset", c.invoked)
	}
	for _, fn := range c.invoked {
		if fn != "post_supply" {
			t.Errorf("invoked %v, want only post_supply with batching off", c.invoked)
		}
	}
}
