package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

const (
	stateSAC       = "CCHPT4TEJDPZQDSUVW3NP6A35ROGV4WEFZKT45SKWYCFZSUB7R5HIM7S"
	stateSuccessor = "CBQHNAXSI55GX2GN6D67GK7BHVPSLJUGZQEU7WJ5LKR5PNUCGLIMAO4K"
	stateCanonical = "CDLZFC3SYJYDZT7K67VZ75HPJVIEUVNIXF47ZG2FB2RMQQVU2HHGCYSC"
)

// assetStateStore implements the optional succession, tag and freeze
// capabilities on top of a nil Reader, plus GetAsset for requireAsset; no
// other Reader method is reached by the handlers under test.
type assetStateStore struct {
	Reader

	listed map[string]bool

	succession store.Succession
	gotHops    int

	tags        []string
	tagCounts   []store.TagCount
	tagged      []store.TaggedAsset
	taggedTotal int64
	gotTag      string

	frozen      []store.FrozenAsset
	frozenTotal int64

	gotLimit, gotOffset int
	err                 error
}

func (f *assetStateStore) GetAsset(_ context.Context, sac string) (coverage.Asset, error) {
	if !f.listed[sac] {
		return coverage.Asset{}, store.ErrNotFound
	}
	return coverage.Asset{SAC: sac}, nil
}

func (f *assetStateStore) Succession(_ context.Context, _ string, maxHops int) (store.Succession, error) {
	f.gotHops = maxHops
	return f.succession, f.err
}

func (f *assetStateStore) AssetTags(context.Context, string) ([]string, error) { return f.tags, f.err }

func (f *assetStateStore) TagCounts(context.Context) ([]store.TagCount, error) {
	return f.tagCounts, f.err
}

func (f *assetStateStore) AssetsByTag(_ context.Context, tag string, limit, offset int) ([]store.TaggedAsset, int64, error) {
	f.gotTag, f.gotLimit, f.gotOffset = tag, limit, offset
	return f.tagged, f.taggedTotal, f.err
}

func (f *assetStateStore) FrozenAssets(_ context.Context, limit, offset int) ([]store.FrozenAsset, int64, error) {
	f.gotLimit, f.gotOffset = limit, offset
	return f.frozen, f.frozenTotal, f.err
}

// readerOnly has none of the optional capabilities.
type readerOnly struct{ Reader }

var assetStatePatterns = map[string]bool{
	"/v1/assets/{sac}/succession": true,
	"/v1/assets/frozen":           true,
	"/v1/assets/{sac}/tags":       true,
	"/v1/tags":                    true,
	"/v1/tags/{tag}/assets":       true,
}

// serveAssetState routes req through the route table entries for these
// endpoints, the way Handler registers every route. GET /v1/assets/{sac} is
// registered too, answering 418, so a request that the mux sends to the
// asset document instead of a fixed path fails the test.
func serveAssetState(t *testing.T, st Reader, req *http.Request) *httptest.ResponseRecorder {
	t.Helper()
	s := &Server{Store: st, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	mux := http.NewServeMux()
	found := 0
	for _, rt := range routes() {
		if !assetStatePatterns[rt.Pattern] {
			continue
		}
		found++
		mux.HandleFunc(rt.Method+" "+rt.Pattern, func(w http.ResponseWriter, r *http.Request) { rt.Handle(s, w, r) })
	}
	if found != len(assetStatePatterns) {
		t.Fatalf("route table has %d of the %d asset state routes", found, len(assetStatePatterns))
	}
	mux.HandleFunc("GET /v1/assets/{sac}", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTeapot) })
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func getJSON(t *testing.T, st Reader, path string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	rec := serveAssetState(t, st, httptest.NewRequest(http.MethodGet, path, nil))
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("%s: status %d, body %q is not JSON: %v", path, rec.Code, rec.Body.String(), err)
	}
	return rec, body
}

func errCode(body map[string]any) string {
	code, _ := body["code"].(string)
	return code
}

func TestAssetSuccessionChain(t *testing.T) {
	at := time.Date(2026, 12, 1, 9, 30, 0, 0, time.UTC)
	st := &assetStateStore{
		listed: map[string]bool{stateSAC: true},
		succession: store.Succession{
			Links: []store.AliasLink{
				{SAC: stateSAC, Successor: stateSuccessor, Ledger: 100, At: at, TxHash: "aa"},
				{SAC: stateSuccessor, Successor: stateCanonical, Ledger: 200, At: at.Add(time.Hour), TxHash: "bb"},
			},
			Predecessors: []store.AliasLink{{SAC: "CPRED", Successor: stateSAC, Ledger: 50, At: at.Add(-time.Hour), TxHash: "cc"}},
			Assets: map[string]store.SuccessionAsset{
				stateSAC:       {Code: "OLD", Issuer: "GISSUER", Listed: true, Frozen: true},
				stateSuccessor: {Code: "MID", Issuer: "GISSUER", Listed: true},
				stateCanonical: {Code: "NEW", Issuer: "GISSUER", Listed: true},
				"CPRED":        {},
			},
		},
	}
	rec, body := getJSON(t, st, "/v1/assets/"+stateSAC+"/succession?max_hops=5")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %v", rec.Code, body)
	}
	if st.gotHops != 5 {
		t.Errorf("max_hops passed as %d", st.gotHops)
	}
	if body["sac"] != stateSAC || body["successor"] != stateSuccessor || body["contract_resolves_to"] != stateSuccessor ||
		body["canonical"] != stateCanonical || body["hops"] != float64(2) || body["cycle"] != false || body["truncated"] != false {
		t.Fatalf("body %v", body)
	}
	chain := body["chain"].([]any)
	if len(chain) != 3 {
		t.Fatalf("chain %v", chain)
	}
	first, last := chain[0].(map[string]any), chain[2].(map[string]any)
	if first["sac"] != stateSAC || first["code"] != "OLD" || first["frozen"] != true || first["successor"] != stateSuccessor ||
		first["aliased_ledger"] != float64(100) || first["aliased_at"] != "2026-12-01T09:30:00Z" || first["tx_hash"] != "aa" {
		t.Errorf("first %v", first)
	}
	if last["sac"] != stateCanonical || last["code"] != "NEW" || last["successor"] != nil {
		t.Errorf("last %v", last)
	}
	if _, ok := last["aliased_ledger"]; ok {
		t.Errorf("the end of the chain has no alias: %v", last)
	}
	preds := body["predecessors"].([]any)
	if len(preds) != 1 {
		t.Fatalf("predecessors %v", preds)
	}
	if p := preds[0].(map[string]any); p["sac"] != "CPRED" || p["listed"] != false || p["successor"] != stateSAC {
		t.Errorf("predecessor %v", p)
	}
}

func TestAssetSuccessionWithoutAlias(t *testing.T) {
	st := &assetStateStore{
		listed:     map[string]bool{stateSAC: true},
		succession: store.Succession{Assets: map[string]store.SuccessionAsset{stateSAC: {Code: "PUSD", Listed: true}}},
	}
	rec, body := getJSON(t, st, "/v1/assets/"+stateSAC+"/succession")
	if rec.Code != http.StatusOK || st.gotHops != defaultSuccessionHops {
		t.Fatalf("status %d hops %d", rec.Code, st.gotHops)
	}
	if body["successor"] != nil || body["contract_resolves_to"] != stateSAC || body["canonical"] != stateSAC || body["hops"] != float64(0) {
		t.Fatalf("body %v", body)
	}
	if chain := body["chain"].([]any); len(chain) != 1 || chain[0].(map[string]any)["sac"] != stateSAC {
		t.Fatalf("chain %v", chain)
	}
	if preds := body["predecessors"].([]any); len(preds) != 0 {
		t.Fatalf("predecessors must be an empty array, got %v", preds)
	}
}

func TestAssetSuccessionCycleAndTruncation(t *testing.T) {
	links := []store.AliasLink{
		{SAC: stateSAC, Successor: stateSuccessor},
		{SAC: stateSuccessor, Successor: stateSAC},
	}
	st := &assetStateStore{listed: map[string]bool{stateSAC: true}, succession: store.Succession{Links: links, Cycle: true}}
	_, body := getJSON(t, st, "/v1/assets/"+stateSAC+"/succession")
	chain := body["chain"].([]any)
	if body["cycle"] != true || body["canonical"] != nil || body["contract_resolves_to"] != stateSuccessor || len(chain) != 2 {
		t.Fatalf("cycle %v", body)
	}
	// The loop is shown by the last asset's successor, not by repeating it.
	if last := chain[1].(map[string]any); last["sac"] != stateSuccessor || last["successor"] != stateSAC {
		t.Fatalf("last %v", last)
	}

	st.succession = store.Succession{Links: links[:1], Truncated: true}
	_, body = getJSON(t, st, "/v1/assets/"+stateSAC+"/succession?max_hops=1")
	chain = body["chain"].([]any)
	if body["truncated"] != true || body["canonical"] != nil || len(chain) != 2 ||
		chain[1].(map[string]any)["sac"] != stateSuccessor || chain[1].(map[string]any)["successor"] != nil {
		t.Fatalf("truncated %v", body)
	}
}

func TestAssetSuccessionErrors(t *testing.T) {
	st := &assetStateStore{listed: map[string]bool{stateSAC: true}}
	cases := []struct {
		path   string
		status int
		code   string
	}{
		{"/v1/assets/not-a-sac/succession", http.StatusBadRequest, codeInvalidSAC},
		{"/v1/assets/" + stateSAC + "/succession?max_hops=0", http.StatusBadRequest, codeInvalidMaxHops},
		{"/v1/assets/" + stateSAC + "/succession?max_hops=65", http.StatusBadRequest, codeInvalidMaxHops},
		{"/v1/assets/" + stateSAC + "/succession?max_hops=x", http.StatusBadRequest, codeInvalidMaxHops},
		{"/v1/assets/" + stateSuccessor + "/succession", http.StatusNotFound, codeAssetNotListed},
	}
	for _, tc := range cases {
		rec, body := getJSON(t, st, tc.path)
		if rec.Code != tc.status || errCode(body) != tc.code {
			t.Errorf("%s: %d %v, want %d %s", tc.path, rec.Code, body, tc.status, tc.code)
		}
	}
	st.err = errors.New("db down")
	if rec, body := getJSON(t, st, "/v1/assets/"+stateSAC+"/succession"); rec.Code != http.StatusInternalServerError || errCode(body) != codeInternal {
		t.Errorf("store error: %d %v", rec.Code, body)
	}
}

func TestFrozenAssets(t *testing.T) {
	reason, by, successor := "migrated", "GADMIN", stateSuccessor
	st := &assetStateStore{
		frozen: []store.FrozenAsset{
			{SAC: stateSAC, Code: "OLD", Issuer: "GISSUER", Listed: true, Reason: &reason, FrozenBy: &by,
				FrozenLedger: 300, FrozenAt: time.Date(2026, 12, 2, 0, 0, 0, 0, time.FixedZone("x", 3600)), TxHash: "ff", Successor: &successor},
			{SAC: stateCanonical, FrozenLedger: 200, FrozenAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
		},
		frozenTotal: 5,
	}
	// /v1/assets/frozen must reach this handler, not /v1/assets/{sac}.
	rec, body := getJSON(t, st, "/v1/assets/frozen?limit=2&offset=1")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %v", rec.Code, body)
	}
	if st.gotLimit != 2 || st.gotOffset != 1 || rec.Header().Get("X-Total-Count") != "5" || body["next_offset"] != float64(3) {
		t.Fatalf("paging limit=%d offset=%d total=%q body=%v", st.gotLimit, st.gotOffset, rec.Header().Get("X-Total-Count"), body)
	}
	list := body["frozen_assets"].([]any)
	first, second := list[0].(map[string]any), list[1].(map[string]any)
	if first["sac"] != stateSAC || first["reason"] != "migrated" || first["frozen_by"] != "GADMIN" || first["successor"] != stateSuccessor ||
		first["frozen_ledger"] != float64(300) || first["frozen_at"] != "2026-12-01T23:00:00Z" || first["listed"] != true {
		t.Errorf("first %v", first)
	}
	if second["reason"] != nil || second["frozen_by"] != nil || second["successor"] != nil || second["listed"] != false {
		t.Errorf("second %v", second)
	}

	st.frozen, st.frozenTotal = nil, 0
	rec, body = getJSON(t, st, "/v1/assets/frozen")
	if rec.Code != http.StatusOK || rec.Header().Get("X-Total-Count") != "0" || st.gotLimit != 100 || st.gotOffset != 0 {
		t.Fatalf("empty: %d %v", rec.Code, body)
	}
	if list := body["frozen_assets"].([]any); len(list) != 0 {
		t.Fatalf("frozen_assets %v", list)
	}
	if _, ok := body["next_offset"]; ok {
		t.Error("next_offset on the last page")
	}
}

func TestFrozenAssetsErrors(t *testing.T) {
	for _, path := range []string{"/v1/assets/frozen?limit=0", "/v1/assets/frozen?limit=1001", "/v1/assets/frozen?offset=-1"} {
		if rec, body := getJSON(t, &assetStateStore{}, path); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %v", path, rec.Code, body)
		}
	}
	st := &assetStateStore{err: errors.New("db down")}
	if rec, _ := getJSON(t, st, "/v1/assets/frozen"); rec.Code != http.StatusInternalServerError {
		t.Errorf("store error: %d", rec.Code)
	}
}

func TestAssetTagEndpoints(t *testing.T) {
	st := &assetStateStore{
		listed:      map[string]bool{stateSAC: true},
		tags:        []string{"stablecoin", "usd"},
		tagCounts:   []store.TagCount{{Tag: "stablecoin", Assets: 3}, {Tag: "usd", Assets: 1}},
		tagged:      []store.TaggedAsset{{SAC: stateSAC, Code: "USDX", Issuer: "GISSUER", Listed: true, Tags: []string{"stablecoin", "usd"}, UpdatedLedger: 42, UpdatedAt: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)}},
		taggedTotal: 3,
	}
	rec, body := getJSON(t, st, "/v1/assets/"+stateSAC+"/tags")
	if rec.Code != http.StatusOK || body["sac"] != stateSAC || strings.Join(toStrings(body["tags"]), ",") != "stablecoin,usd" {
		t.Fatalf("asset tags %d %v", rec.Code, body)
	}

	rec, body = getJSON(t, st, "/v1/tags")
	tags := body["tags"].([]any)
	if rec.Code != http.StatusOK || len(tags) != 2 || tags[0].(map[string]any)["tag"] != "stablecoin" || tags[0].(map[string]any)["assets"] != float64(3) {
		t.Fatalf("tags %d %v", rec.Code, body)
	}

	rec, body = getJSON(t, st, "/v1/tags/stablecoin/assets?limit=1")
	if rec.Code != http.StatusOK || st.gotTag != "stablecoin" || st.gotLimit != 1 || rec.Header().Get("X-Total-Count") != "3" ||
		body["tag"] != "stablecoin" || body["next_offset"] != float64(1) {
		t.Fatalf("tagged %d %v", rec.Code, body)
	}
	a := body["assets"].([]any)[0].(map[string]any)
	if a["sac"] != stateSAC || a["code"] != "USDX" || a["tagged_ledger"] != float64(42) || a["tagged_at"] != "2026-12-03T00:00:00Z" ||
		strings.Join(toStrings(a["tags"]), ",") != "stablecoin,usd" {
		t.Errorf("asset %v", a)
	}

	// Empty results are empty arrays, not null.
	empty := &assetStateStore{listed: map[string]bool{stateSAC: true}}
	if _, body := getJSON(t, empty, "/v1/assets/"+stateSAC+"/tags"); body["tags"] == nil {
		t.Errorf("untagged asset %v", body)
	}
	if _, body := getJSON(t, empty, "/v1/tags"); body["tags"] == nil {
		t.Errorf("no tags %v", body)
	}
	if _, body := getJSON(t, empty, "/v1/tags/gold/assets"); body["assets"] == nil {
		t.Errorf("no tagged assets %v", body)
	}
}

func TestAssetTagErrors(t *testing.T) {
	st := &assetStateStore{listed: map[string]bool{stateSAC: true}}
	cases := []struct {
		path   string
		status int
		code   string
	}{
		{"/v1/tags/" + strings.Repeat("a", 33) + "/assets", http.StatusBadRequest, codeInvalidTag},
		{"/v1/tags/stable-coin/assets", http.StatusBadRequest, codeInvalidTag},
		{"/v1/tags/stable%20coin/assets", http.StatusBadRequest, codeInvalidTag},
		{"/v1/tags/stablecoin/assets?offset=x", http.StatusBadRequest, codeInvalidOffset},
		{"/v1/assets/nope/tags", http.StatusBadRequest, codeInvalidSAC},
		{"/v1/assets/" + stateSuccessor + "/tags", http.StatusNotFound, codeAssetNotListed},
	}
	for _, tc := range cases {
		rec, body := getJSON(t, st, tc.path)
		if rec.Code != tc.status || errCode(body) != tc.code {
			t.Errorf("%s: %d %v, want %d %s", tc.path, rec.Code, body, tc.status, tc.code)
		}
	}
}

func TestAssetStateEndpointsWithoutStoreSupport(t *testing.T) {
	for _, path := range []string{
		"/v1/assets/" + stateSAC + "/succession",
		"/v1/assets/frozen",
		"/v1/assets/" + stateSAC + "/tags",
		"/v1/tags",
		"/v1/tags/stablecoin/assets",
	} {
		rec, body := getJSON(t, readerOnly{}, path)
		if rec.Code != http.StatusNotImplemented || errCode(body) != codeAssetStateUnsupported {
			t.Errorf("%s: %d %v", path, rec.Code, body)
		}
	}
}

func toStrings(v any) []string {
	var out []string
	for _, s := range v.([]any) {
		out = append(out, s.(string))
	}
	return out
}
