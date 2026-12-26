package api

import (
	"context"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// Asset succession, tags and freezes: GET /v1/assets/{sac}/succession,
// /v1/assets/frozen, /v1/assets/{sac}/tags, /v1/tags and /v1/tags/{tag}/assets.
//
// The store capabilities behind them are optional interfaces rather than part
// of Reader: *store.Store implements all of them, and a Reader that does not
// (a test fake, say) answers 501 instead of failing to compile.

type successionReader interface {
	Succession(ctx context.Context, sac string, maxHops int) (store.Succession, error)
}

type assetTagReader interface {
	AssetTags(ctx context.Context, sac string) ([]string, error)
	TagCounts(ctx context.Context) ([]store.TagCount, error)
	AssetsByTag(ctx context.Context, tag string, limit, offset int) ([]store.TaggedAsset, int64, error)
}

type frozenAssetReader interface {
	FrozenAssets(ctx context.Context, limit, offset int) ([]store.FrozenAsset, int64, error)
}

const (
	codeAssetStateUnsupported = "not_implemented"
	codeInvalidTag            = "invalid_tag"
	codeInvalidMaxHops        = "invalid_max_hops"
)

// Succession walks at most maxSuccessionHops aliases; the default is enough
// for any chain an admin would build, and the cap bounds the query.
const (
	defaultSuccessionHops = 16
	maxSuccessionHops     = 64
)

// tagPattern is a Soroban Symbol: up to 32 letters, digits and underscores.
var tagPattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,32}$`)

func (s *Server) assetStateUnsupported(w http.ResponseWriter) {
	writeError(w, http.StatusNotImplemented, codeAssetStateUnsupported, "this endpoint is not supported by the configured store")
}

// successionAssetJSON is one asset on a succession chain.
type successionAssetJSON struct {
	SAC    string `json:"sac"`
	Code   string `json:"code,omitempty"`
	Issuer string `json:"issuer,omitempty"`
	// Listed is false for an address the indexer has no asset_listed for.
	Listed bool `json:"listed"`
	Frozen bool `json:"frozen"`
	// Successor and the fields after it describe the alias from this asset,
	// and are absent on the asset that ends the chain.
	Successor     *string    `json:"successor"`
	AliasedLedger *uint32    `json:"aliased_ledger,omitempty"`
	AliasedAt     *time.Time `json:"aliased_at,omitempty"`
	TxHash        string     `json:"tx_hash,omitempty"`
}

// successionJSON is GET /v1/assets/{sac}/succession.
type successionJSON struct {
	SAC string `json:"sac"`
	// Successor is the asset's own alias, if it has one.
	Successor *string `json:"successor"`
	// ContractResolvesTo is the asset coverage() and is_covered() read for
	// SAC on chain. The contract follows one alias, so it is Successor when
	// there is one and SAC otherwise, however long the chain.
	ContractResolvesTo string `json:"contract_resolves_to"`
	// Canonical is the asset the chain ends at: the first one with no alias.
	// It is null when the chain loops or is longer than max_hops.
	Canonical    *string               `json:"canonical"`
	Hops         int                   `json:"hops"`
	Cycle        bool                  `json:"cycle"`
	Truncated    bool                  `json:"truncated"`
	Chain        []successionAssetJSON `json:"chain"`
	Predecessors []successionAssetJSON `json:"predecessors"`
}

// assetSuccession follows an asset's alias chain to the asset that replaced
// it, and lists the assets that name it as their successor.
func (s *Server) assetSuccession(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(successionReader)
	if !ok {
		s.assetStateUnsupported(w)
		return
	}
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	maxHops, ok := parseMaxHops(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	got, err := reader.Succession(r.Context(), sac, maxHops)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, successionBody(sac, got))
}

func successionBody(sac string, got store.Succession) successionJSON {
	describe := func(addr string) successionAssetJSON {
		a := got.Assets[addr]
		return successionAssetJSON{SAC: addr, Code: a.Code, Issuer: a.Issuer, Listed: a.Listed, Frozen: a.Frozen}
	}
	withLink := func(node successionAssetJSON, l store.AliasLink) successionAssetJSON {
		successor, ledger, at := l.Successor, l.Ledger, l.At
		node.Successor, node.AliasedLedger, node.AliasedAt, node.TxHash = &successor, &ledger, &at, l.TxHash
		return node
	}

	out := successionJSON{
		SAC:                sac,
		ContractResolvesTo: sac,
		Hops:               len(got.Links),
		Cycle:              got.Cycle,
		Truncated:          got.Truncated,
		Chain:              []successionAssetJSON{},
		Predecessors:       []successionAssetJSON{},
	}
	// The chain lists each asset once: the requested one, then the successor
	// of each link. In a cycle the last link points back at an asset already
	// listed; past max_hops the last asset's own alias is not followed.
	current := sac
	for _, l := range got.Links {
		out.Chain = append(out.Chain, withLink(describe(current), l))
		current = l.Successor
	}
	if !got.Cycle {
		out.Chain = append(out.Chain, describe(current))
	}
	if len(got.Links) > 0 {
		successor := got.Links[0].Successor
		out.Successor = &successor
		out.ContractResolvesTo = successor
	}
	if !got.Cycle && !got.Truncated {
		canonical := current
		out.Canonical = &canonical
	}
	for _, l := range got.Predecessors {
		out.Predecessors = append(out.Predecessors, withLink(describe(l.SAC), l))
	}
	return out
}

func parseMaxHops(w http.ResponseWriter, r *http.Request) (int, bool) {
	v := r.URL.Query().Get("max_hops")
	if v == "" {
		return defaultSuccessionHops, true
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > maxSuccessionHops {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidMaxHops,
			"max_hops must be between 1 and "+strconv.Itoa(maxSuccessionHops),
			map[string]any{"parameter": "max_hops", "value": v})
		return 0, false
	}
	return n, true
}

// frozenAssetJSON is one entry of GET /v1/assets/frozen.
type frozenAssetJSON struct {
	SAC          string    `json:"sac"`
	Code         string    `json:"code,omitempty"`
	Issuer       string    `json:"issuer,omitempty"`
	Listed       bool      `json:"listed"`
	Reason       *string   `json:"reason"`
	FrozenBy     *string   `json:"frozen_by"`
	FrozenLedger uint32    `json:"frozen_ledger"`
	FrozenAt     time.Time `json:"frozen_at"`
	TxHash       string    `json:"tx_hash,omitempty"`
	Successor    *string   `json:"successor"`
}

// frozenAssets lists the assets the coverage ledger currently refuses reports
// for, most recently frozen first. X-Total-Count is how many are frozen.
func (s *Server) frozenAssets(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(frozenAssetReader)
	if !ok {
		s.assetStateUnsupported(w)
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	offset, ok := parseOffset(w, r)
	if !ok {
		return
	}
	list, total, err := reader.FrozenAssets(r.Context(), limit, offset)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]frozenAssetJSON, 0, len(list))
	for _, a := range list {
		out = append(out, frozenAssetJSON{
			SAC: a.SAC, Code: a.Code, Issuer: a.Issuer, Listed: a.Listed,
			Reason: a.Reason, FrozenBy: a.FrozenBy, FrozenLedger: a.FrozenLedger,
			FrozenAt: a.FrozenAt.UTC(), TxHash: a.TxHash, Successor: a.Successor,
		})
	}
	body := map[string]any{"frozen_assets": out}
	if next := offset + len(list); len(list) > 0 && int64(next) < total {
		body["next_offset"] = next
	}
	w.Header().Set("X-Total-Count", strconv.FormatInt(total, 10))
	writeJSON(w, http.StatusOK, body)
}

// assetTags returns one asset's current tags.
func (s *Server) assetTags(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(assetTagReader)
	if !ok {
		s.assetStateUnsupported(w)
		return
	}
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	tags, err := reader.AssetTags(r.Context(), sac)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if tags == nil {
		tags = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"sac": sac, "tags": tags})
}

type tagCountJSON struct {
	Tag    string `json:"tag"`
	Assets int64  `json:"assets"`
}

// listTags returns every tag in use with how many assets carry it.
func (s *Server) listTags(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(assetTagReader)
	if !ok {
		s.assetStateUnsupported(w)
		return
	}
	counts, err := reader.TagCounts(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]tagCountJSON, 0, len(counts))
	for _, c := range counts {
		out = append(out, tagCountJSON{Tag: c.Tag, Assets: c.Assets})
	}
	writeJSON(w, http.StatusOK, map[string]any{"tags": out})
}

type taggedAssetJSON struct {
	SAC          string    `json:"sac"`
	Code         string    `json:"code,omitempty"`
	Issuer       string    `json:"issuer,omitempty"`
	Listed       bool      `json:"listed"`
	Tags         []string  `json:"tags"`
	TaggedLedger uint32    `json:"tagged_ledger"`
	TaggedAt     time.Time `json:"tagged_at"`
}

// tagAssets lists the assets carrying a tag, by asset code. X-Total-Count is
// how many carry it.
func (s *Server) tagAssets(w http.ResponseWriter, r *http.Request) {
	reader, ok := s.Store.(assetTagReader)
	if !ok {
		s.assetStateUnsupported(w)
		return
	}
	tag := r.PathValue("tag")
	if !tagPattern.MatchString(tag) {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidTag,
			"tag must be 1 to 32 letters, digits or underscores", map[string]any{"parameter": "tag", "value": tag})
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	offset, ok := parseOffset(w, r)
	if !ok {
		return
	}
	list, total, err := reader.AssetsByTag(r.Context(), tag, limit, offset)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	out := make([]taggedAssetJSON, 0, len(list))
	for _, a := range list {
		tags := a.Tags
		if tags == nil {
			tags = []string{}
		}
		out = append(out, taggedAssetJSON{
			SAC: a.SAC, Code: a.Code, Issuer: a.Issuer, Listed: a.Listed, Tags: tags,
			TaggedLedger: a.UpdatedLedger, TaggedAt: a.UpdatedAt.UTC(),
		})
	}
	body := map[string]any{"tag": tag, "assets": out}
	if next := offset + len(list); len(list) > 0 && int64(next) < total {
		body["next_offset"] = next
	}
	w.Header().Set("X-Total-Count", strconv.FormatInt(total, 10))
	writeJSON(w, http.StatusOK, body)
}
