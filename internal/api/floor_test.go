package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

type floorFake struct {
	*fake
	groups []store.AssetFloorGroup
	err    error
	asked  string
}

func (f *floorFake) AssetCoverageFloor(_ context.Context, sac string) ([]store.AssetFloorGroup, error) {
	f.asked = sac
	return f.groups, f.err
}

// The fixture asset is covered at 10 200 bps: 1 020 reserves over 1 000 supply.
const fixtureCoverageBps = 10_200

func TestFloorEndpointWithNoGroup(t *testing.T) {
	f := &floorFake{fake: newFake()}
	srv := serveReader(t, f, NetworkInfo{})

	body := get(t, srv, "/v1/assets/"+sac+"/floor", http.StatusOK)
	if body["sac"] != sac || f.asked != sac {
		t.Errorf("sac = %v, store asked for %q", body["sac"], f.asked)
	}
	// No group names the asset, so it has no floor and is not failing one.
	if body["floor_bps"] != nil || body["meets_floor"] != nil {
		t.Errorf("ungrouped asset: floor_bps = %v, meets_floor = %v; want both null",
			body["floor_bps"], body["meets_floor"])
	}
	if got := body["coverage_bps"].(float64); got != fixtureCoverageBps {
		t.Errorf("coverage_bps = %v, want %d", got, fixtureCoverageBps)
	}
	if list, ok := body["groups"].([]any); !ok || len(list) != 0 {
		t.Errorf("groups = %v, want an empty array", body["groups"])
	}
}

func TestFloorEndpointTakesTheStrictestGroup(t *testing.T) {
	at := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	f := &floorFake{fake: newFake(), groups: []store.AssetFloorGroup{
		{GroupID: "strict", MinCoverageBps: 10_500, UpdatedLedger: 120, UpdatedAt: at},
		{GroupID: "loose", MinCoverageBps: 9_000, UpdatedLedger: 110, UpdatedAt: at},
	}}
	srv := serveReader(t, f, NetworkInfo{})

	body := get(t, srv, "/v1/assets/"+sac+"/floor", http.StatusOK)
	// An asset in two groups has to satisfy both, so the strictest binds — and
	// 10 200 bps of coverage does not reach 10 500.
	if got := body["floor_bps"].(float64); got != 10_500 {
		t.Errorf("floor_bps = %v, want 10500", got)
	}
	if body["meets_floor"] != false {
		t.Errorf("meets_floor = %v, want false: 10200 bps is short of 10500", body["meets_floor"])
	}
	if list := body["groups"].([]any); len(list) != 2 ||
		list[0].(map[string]any)["group_id"] != "strict" {
		t.Errorf("groups = %v, want both with the strictest first", body["groups"])
	}
}

func TestFloorEndpointMeetsTheFloor(t *testing.T) {
	f := &floorFake{fake: newFake(), groups: []store.AssetFloorGroup{
		{GroupID: "loose", MinCoverageBps: 10_000},
	}}
	srv := serveReader(t, f, NetworkInfo{})

	body := get(t, srv, "/v1/assets/"+sac+"/floor", http.StatusOK)
	if body["meets_floor"] != true {
		t.Errorf("meets_floor = %v, want true: 10200 bps clears 10000", body["meets_floor"])
	}
}

func TestFloorEndpointWithoutCoverage(t *testing.T) {
	f := &floorFake{fake: newFake(), groups: []store.AssetFloorGroup{
		{GroupID: "strict", MinCoverageBps: 10_000},
	}}
	// No report, so the asset has no coverage figure to judge the floor by.
	f.fake.reports = nil
	srv := serveReader(t, f, NetworkInfo{})

	body := get(t, srv, "/v1/assets/"+sac+"/floor", http.StatusOK)
	if body["coverage_bps"] != nil || body["meets_floor"] != nil {
		t.Errorf("coverage_bps = %v, meets_floor = %v; want both null when coverage is unknown",
			body["coverage_bps"], body["meets_floor"])
	}
	if got := body["floor_bps"].(float64); got != 10_000 {
		t.Errorf("floor_bps = %v, want the floor to be served regardless", got)
	}
}

func TestFloorEndpointErrors(t *testing.T) {
	srv := serveReader(t, &floorFake{fake: newFake()}, NetworkInfo{})
	if body := get(t, srv, "/v1/assets/nope/floor", http.StatusBadRequest); body["code"] != codeInvalidSAC {
		t.Errorf("bad sac code = %v", body["code"])
	}

	unlisted := "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"
	if body := get(t, srv, "/v1/assets/"+unlisted+"/floor", http.StatusNotFound); body["code"] != codeAssetNotListed {
		t.Errorf("unlisted asset code = %v", body["code"])
	}

	// A store that does not index groups says so rather than claiming no floor.
	plain := serveReader(t, newFake(), NetworkInfo{})
	if body := get(t, plain, "/v1/assets/"+sac+"/floor", http.StatusNotImplemented); body["code"] != codeUnsupportedByStore {
		t.Errorf("unsupported store code = %v", body["code"])
	}
}
