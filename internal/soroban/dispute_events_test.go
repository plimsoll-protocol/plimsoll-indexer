package soroban

import (
	"math/big"
	"strings"
	"testing"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
)

func eventInfo(t *testing.T, value *xdr.ScVal, topics ...xdr.ScVal) protocol.EventInfo {
	t.Helper()
	e := protocol.EventInfo{ID: "0000000042-1", Ledger: 42, LedgerClosedAt: "2026-12-01T12:00:00Z", TransactionHash: "tx"}
	for _, topic := range topics {
		e.TopicXDR = append(e.TopicXDR, b64(t, topic))
	}
	if value != nil {
		e.ValueXDR = b64(t, *value)
	}
	return e
}

func TestDecodeDisputeEvents(t *testing.T) {
	sac, watcher := check(t)(AddressVal(cAddr)), check(t)(AddressVal(gAddr))
	data := mapVal("disputer", watcher, "hold_until_ledger", U32Val(17322))

	got, err := Decode(eventInfo(t, &data, sym("report_disputed"), sac, u64(1_790_000_000)))
	if err != nil {
		t.Fatal(err)
	}
	opened, ok := got.(ReportDisputed)
	if !ok || opened.SAC != cAddr || opened.AsOf.Unix() != 1_790_000_000 || opened.Disputer != gAddr ||
		opened.HoldUntilLedger != 17322 || opened.Ledger != 42 {
		t.Fatalf("report_disputed = %#v", got)
	}

	// A contract event with no data fields carries void.
	void := xdr.ScVal{Type: xdr.ScValTypeScvVoid}
	got, err = Decode(eventInfo(t, &void, sym("dispute_resolved"), sac, u64(1_790_000_000)))
	if err != nil {
		t.Fatal(err)
	}
	if resolved, ok := got.(DisputeResolved); !ok || resolved.SAC != cAddr || !resolved.AsOf.Equal(opened.AsOf) {
		t.Fatalf("dispute_resolved = %#v", got)
	}
}

// The registry's own report_disputed must not be mistaken for the ledger's, and
// must not stop the page it arrives in.
func TestDecodeIgnoresRegistryDispute(t *testing.T) {
	id := check(t)(BytesN32Val(strings.Repeat("ab", 32)))
	data := mapVal("watcher", check(t)(AddressVal(gAddr)), "dispute_count", U32Val(1))
	got, err := Decode(eventInfo(t, &data, sym("report_disputed"), id))
	if got != nil || err != nil {
		t.Fatalf("registry report_disputed = %#v, %v; want it ignored", got, err)
	}
}

func TestDecodeDisputeRejectsMissingHold(t *testing.T) {
	data := mapVal("disputer", check(t)(AddressVal(gAddr)))
	_, err := Decode(eventInfo(t, &data, sym("report_disputed"), check(t)(AddressVal(cAddr)), u64(1)))
	if err == nil || !strings.Contains(err.Error(), "hold_until_ledger") {
		t.Fatalf("err = %v, want the missing field named", err)
	}
}

func TestDecodeDisputeBondEvents(t *testing.T) {
	sac, watcher := check(t)(AddressVal(cAddr)), check(t)(AddressVal(gAddr))
	asOf := u64(1_790_000_000)
	amount := check(t)(I128Val(big.NewInt(250_0000000)))

	lockedData := mapVal("disputer", watcher, "amount", amount)
	got, err := Decode(eventInfo(t, &lockedData, sym(EventBondLocked), sac, asOf))
	if err != nil {
		t.Fatal(err)
	}
	locked, ok := got.(BondLocked)
	if !ok || locked.SAC != cAddr || locked.Disputer != gAddr || locked.AsOf.Unix() != 1_790_000_000 ||
		locked.Amount.Cmp(big.NewInt(250_0000000)) != 0 || locked.Ledger != 42 {
		t.Fatalf("bond_locked = %#v", got)
	}

	forfeited := true
	releasedData := mapVal("disputer", watcher, "amount", amount, "forfeited",
		xdr.ScVal{Type: xdr.ScValTypeScvBool, B: &forfeited})
	got, err = Decode(eventInfo(t, &releasedData, sym(EventBondReleased), sac, asOf))
	if err != nil {
		t.Fatal(err)
	}
	released, ok := got.(BondReleased)
	if !ok || !released.Forfeited || released.Disputer != gAddr || released.Amount.Cmp(big.NewInt(250_0000000)) != 0 {
		t.Fatalf("bond_released = %#v", got)
	}

	// forfeited is optional so a release-only layout still decodes.
	plain := mapVal("disputer", watcher, "amount", amount)
	got, err = Decode(eventInfo(t, &plain, sym(EventBondReleased), sac, asOf))
	if err != nil {
		t.Fatal(err)
	}
	if released, ok := got.(BondReleased); !ok || released.Forfeited {
		t.Fatalf("bond_released without forfeited = %#v", got)
	}
}
