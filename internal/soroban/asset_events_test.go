package soroban

import (
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/strkey"
	"github.com/stellar/go-stellar-sdk/xdr"
)

// otherContract is a second valid contract strkey, distinct from cAddr.
func otherContract(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	raw[0] = 0x42
	s, err := strkey.Encode(strkey.VersionByteContract, raw)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func symVec(names ...string) xdr.ScVal {
	vec := xdr.ScVec{}
	for _, n := range names {
		vec = append(vec, sym(n))
	}
	p := &vec
	return xdr.ScVal{Type: xdr.ScValTypeScvVec, Vec: &p}
}

func assetEvent(t *testing.T, name string, value *xdr.ScVal, topics ...xdr.ScVal) protocol.EventInfo {
	t.Helper()
	ev := protocol.EventInfo{
		ID:              "0000000042-0000000001",
		Ledger:          42,
		LedgerClosedAt:  "2026-12-01T08:00:00Z",
		ContractID:      "CLEDGER",
		TransactionHash: "feed",
		TopicXDR:        []string{b64(t, sym(name))},
	}
	for _, topic := range topics {
		ev.TopicXDR = append(ev.TopicXDR, b64(t, topic))
	}
	if value != nil {
		ev.ValueXDR = b64(t, *value)
	}
	return ev
}

func TestDecodeAssetAliased(t *testing.T) {
	successor := otherContract(t)
	empty := mapVal()
	ev := assetEvent(t, EventAssetAliased, &empty,
		check(t)(AddressVal(cAddr)), check(t)(AddressVal(successor)))
	got, err := Decode(ev)
	if err != nil {
		t.Fatal(err)
	}
	a, ok := got.(AssetAliased)
	if !ok {
		t.Fatalf("got %T", got)
	}
	if a.Old != cAddr || a.New != successor {
		t.Errorf("%+v", a)
	}
	if a.Ledger != 42 || a.TxHash != "feed" || a.ClosedAt.Format("2006-01-02T15:04:05Z07:00") != "2026-12-01T08:00:00Z" {
		t.Errorf("meta %+v", a.Meta)
	}
}

func TestDecodeAssetAliasedSurvivesReplay(t *testing.T) {
	// replay decodes events rebuilt from raw_events; the result must match
	// what live ingestion decoded.
	successor := otherContract(t)
	ev := assetEvent(t, EventAssetAliased, nil,
		check(t)(AddressVal(cAddr)), check(t)(AddressVal(successor)))
	got, err := Decode(NewRawEvent(ev).Info())
	if err != nil {
		t.Fatal(err)
	}
	if a := got.(AssetAliased); a.Old != cAddr || a.New != successor || a.ID != ev.ID {
		t.Errorf("%+v", a)
	}
}

func TestDecodeAssetAliasedRejectsBadTopics(t *testing.T) {
	cases := map[string][]xdr.ScVal{
		"missing successor": {check(t)(AddressVal(cAddr))},
		"successor not an address": {
			check(t)(AddressVal(cAddr)), str(otherContract(t)),
		},
		"aliased to itself": {
			check(t)(AddressVal(cAddr)), check(t)(AddressVal(cAddr)),
		},
	}
	for name, topics := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(assetEvent(t, EventAssetAliased, nil, topics...)); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestDecodeAssetTagsUpdatedSortsAndDeduplicates(t *testing.T) {
	value := mapVal("tags", symVec("stablecoin", "fiat_backed", "stablecoin", "usd"))
	got, err := Decode(assetEvent(t, EventAssetTagsUpdated, &value, check(t)(AddressVal(cAddr))))
	if err != nil {
		t.Fatal(err)
	}
	a, ok := got.(AssetTagsUpdated)
	if !ok {
		t.Fatalf("got %T", got)
	}
	if a.SAC != cAddr || strings.Join(a.Tags, ",") != "fiat_backed,stablecoin,usd" {
		t.Errorf("%+v", a)
	}
}

func TestDecodeAssetTagsUpdatedEmptyClears(t *testing.T) {
	value := mapVal("tags", symVec())
	got, err := Decode(assetEvent(t, EventAssetTagsUpdated, &value, check(t)(AddressVal(cAddr))))
	if err != nil {
		t.Fatal(err)
	}
	a := got.(AssetTagsUpdated)
	if a.Tags == nil || len(a.Tags) != 0 {
		t.Errorf("want an empty, non-nil tag set, got %#v", a.Tags)
	}
}

func TestDecodeAssetTagsUpdatedRejectsMalformed(t *testing.T) {
	many := make([]string, MaxAssetTags+1)
	for i := range many {
		many[i] = "t" + strings.Repeat("x", i)
	}
	cases := map[string]xdr.ScVal{
		"no tags field":    mapVal(),
		"tags not a vec":   mapVal("tags", sym("stablecoin")),
		"tag not a symbol": mapVal("tags", func() xdr.ScVal { v := symVec("ok"); (**v.Vec)[0] = str("ok"); return v }()),
		"empty tag":        mapVal("tags", symVec("")),
		"too many tags":    mapVal("tags", symVec(many...)),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(assetEvent(t, EventAssetTagsUpdated, &value, check(t)(AddressVal(cAddr)))); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestDecodeAssetFrozen(t *testing.T) {
	admin := check(t)(AddressVal(gAddr))
	none := xdr.ScVal{Type: xdr.ScValTypeScvVoid}
	cases := []struct {
		name       string
		value      *xdr.ScVal
		wantReason string
		wantBy     string
	}{
		{name: "string reason and admin", value: ptr(mapVal("reason", str("migrated to v2"), "by", admin)),
			wantReason: "migrated to v2", wantBy: gAddr},
		{name: "symbol reason", value: ptr(mapVal("reason", sym("deprecated"))), wantReason: "deprecated"},
		{name: "void fields", value: ptr(mapVal("reason", none, "by", none))},
		{name: "empty map", value: ptr(mapVal())},
		{name: "void data", value: &none},
		{name: "no data", value: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Decode(assetEvent(t, EventAssetFrozen, tc.value, check(t)(AddressVal(cAddr))))
			if err != nil {
				t.Fatal(err)
			}
			f, ok := got.(AssetFrozen)
			if !ok {
				t.Fatalf("got %T", got)
			}
			if f.SAC != cAddr {
				t.Errorf("sac %q", f.SAC)
			}
			if deref(f.Reason) != tc.wantReason || (f.Reason == nil) != (tc.wantReason == "") {
				t.Errorf("reason %v, want %q", f.Reason, tc.wantReason)
			}
			if deref(f.By) != tc.wantBy || (f.By == nil) != (tc.wantBy == "") {
				t.Errorf("by %v, want %q", f.By, tc.wantBy)
			}
		})
	}
}

func TestDecodeAssetFrozenRejectsWrongTypes(t *testing.T) {
	cases := map[string]xdr.ScVal{
		"reason is a number": mapVal("reason", u64(7)),
		"by is a string":     mapVal("by", str(gAddr)),
		"data is a symbol":   sym("frozen"),
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Decode(assetEvent(t, EventAssetFrozen, &value, check(t)(AddressVal(cAddr)))); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}

func TestDecodeAssetUnfrozen(t *testing.T) {
	got, err := Decode(assetEvent(t, EventAssetUnfrozen, nil, check(t)(AddressVal(cAddr))))
	if err != nil {
		t.Fatal(err)
	}
	if u, ok := got.(AssetUnfrozen); !ok || u.SAC != cAddr {
		t.Fatalf("got %#v", got)
	}
	if _, err := Decode(assetEvent(t, EventAssetUnfrozen, nil)); err == nil {
		t.Fatal("expected an error for a missing sac topic")
	}
}

func ptr(v xdr.ScVal) *xdr.ScVal { return &v }

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
