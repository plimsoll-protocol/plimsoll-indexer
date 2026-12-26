package soroban

import (
	"fmt"
	"sort"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// Asset succession, tag and freeze events from the coverage ledger.
//
// asset_aliased is emitted by released contracts (plimsoll-contracts#80): the
// admin registers new as the successor of the deprecated asset old. Both
// addresses are topics and the data is an empty map.
//
//	asset_aliased      topics (sym, old, new)  data {}
//
// The other three follow open contracts issues and are not emitted by a
// released contract yet. Their shapes match the events the contracts already
// publish for the same kind of change, so the indexer stores them from the
// first ledger they appear on:
//
//   - plimsoll-contracts#251 (asset tag system): the admin labels an asset
//     with category tags. Like the registry's reporter_tags_updated, the event
//     carries the asset's whole tag set, which replaces the previous one.
//     asset_tags_updated topics (sym, sac)       data { tags: Vec<Symbol> }
//   - plimsoll-contracts#240 (asset freeze): the admin halts new reports for a
//     deprecated or migrated asset, and lifts the freeze again. reason and by
//     are read when present and may be absent or void.
//     asset_frozen       topics (sym, sac)       data { reason: String|Symbol?, by: Address? }
//     asset_unfrozen     topics (sym, sac)       data none or {}
//
// Every raw event is kept in raw_events, so if a contract ships a different
// shape, correcting this decoder and running `plimsoll-indexer replay`
// rebuilds the rows without re-reading RPC.
const (
	EventAssetAliased     = "asset_aliased"
	EventAssetTagsUpdated = "asset_tags_updated"
	EventAssetFrozen      = "asset_frozen"
	EventAssetUnfrozen    = "asset_unfrozen"
)

// MaxAssetTags bounds how many tags one asset_tags_updated event may carry.
// The registry caps a reporter at five; an asset event far beyond that is
// malformed rather than a label set worth storing.
const MaxAssetTags = 32

// AssetAliased records New as the successor of the deprecated asset Old. The
// contract resolves an alias at most one hop: coverage(Old) reads New, but
// New's own alias is not followed.
type AssetAliased struct {
	Meta
	Old string
	New string
}

// AssetTagsUpdated is the complete tag set of an asset after the change,
// sorted and without duplicates. An empty Tags clears every tag.
type AssetTagsUpdated struct {
	Meta
	SAC  string
	Tags []string
}

// AssetFrozen records that the contract stopped accepting reports for SAC.
// Reason and By are nil when the event does not carry them.
type AssetFrozen struct {
	Meta
	SAC    string
	Reason *string
	By     *string
}

// AssetUnfrozen records that a frozen asset accepts reports again.
type AssetUnfrozen struct {
	Meta
	SAC string
}

// decodeAssetEvent decodes the events listed above. Errors are recorded on d,
// so the caller wraps them like every other event.
func decodeAssetEvent(name string, meta Meta, d *decoder, value xdr.ScVal) any {
	switch name {
	case EventAssetAliased:
		out := AssetAliased{Meta: meta, Old: d.topicAddr(1), New: d.topicAddr(2)}
		if d.err == nil && out.Old == out.New {
			d.set(fmt.Errorf("asset aliased to itself: %s", out.Old))
		}
		return out
	case EventAssetTagsUpdated:
		f := d.fields(value)
		out := AssetTagsUpdated{Meta: meta, SAC: d.topicAddr(1)}
		tags, err := symbolSet(d.field(f, "tags"))
		d.set(err)
		out.Tags = tags
		return out
	case EventAssetFrozen:
		out := AssetFrozen{Meta: meta, SAC: d.topicAddr(1)}
		f := optionalFields(d, value)
		out.Reason = optionalField(d, f, "reason", asText)
		out.By = optionalField(d, f, "by", AsAddress)
		return out
	case EventAssetUnfrozen:
		return AssetUnfrozen{Meta: meta, SAC: d.topicAddr(1)}
	default:
		return nil
	}
}

// symbolSet reads a Vec<Symbol> as a sorted set of distinct names.
func symbolSet(v xdr.ScVal) ([]string, error) {
	if v.Type != xdr.ScValTypeScvVec || v.Vec == nil || *v.Vec == nil {
		return nil, fmt.Errorf("%w: want vec, got %s", errType, v.Type)
	}
	items := **v.Vec
	if len(items) > MaxAssetTags {
		return nil, fmt.Errorf("%d tags is more than the %d an asset may carry", len(items), MaxAssetTags)
	}
	seen := make(map[string]bool, len(items))
	out := make([]string, 0, len(items))
	for i, item := range items {
		s, err := AsSymbol(item)
		if err != nil {
			return nil, fmt.Errorf("tag %d: %w", i, err)
		}
		if s == "" {
			return nil, fmt.Errorf("tag %d is empty", i)
		}
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	sort.Strings(out)
	return out, nil
}

// optionalFields reads event data that may be missing altogether: void or an
// absent value give an empty map, anything else must be a symbol-keyed map.
// Decode leaves the value zero when the event has none, and the zero ScVal is
// a bool with no payload.
func optionalFields(d *decoder, v xdr.ScVal) map[string]xdr.ScVal {
	if v.Type == xdr.ScValTypeScvVoid || (v.Type == xdr.ScValTypeScvBool && v.B == nil) {
		return nil
	}
	return d.fields(v)
}

// optionalField decodes f[k] with decode, or returns nil when the key is
// absent or holds void.
func optionalField(d *decoder, f map[string]xdr.ScVal, k string, decode func(xdr.ScVal) (string, error)) *string {
	v, ok := f[k]
	if !ok {
		return nil
	}
	s, err := decodeOptionalString(v, decode)
	if err != nil {
		d.set(fmt.Errorf("field %q: %w", k, err))
	}
	return s
}

// asText accepts the two ways a contract writes short text: String or Symbol.
func asText(v xdr.ScVal) (string, error) {
	if v.Type == xdr.ScValTypeScvSymbol {
		return AsSymbol(v)
	}
	return AsString(v)
}
