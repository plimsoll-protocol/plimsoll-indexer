package soroban

import (
	"math/big"
	"time"

	"github.com/stellar/go-stellar-sdk/xdr"
)

// Dispute events raised by the coverage ledger (plimsoll-contracts#91).
//
//	report_disputed  topics (sym, sac, as_of u64)  data { disputer, hold_until_ledger u32 }
//	dispute_resolved topics (sym, sac, as_of u64)  data none
//	bond_locked      topics (sym, sac, as_of u64)  data { disputer, amount i128 }
//	bond_released    topics (sym, sac, as_of u64)  data { disputer, amount i128, forfeited bool? }
//
// The two bond events are provisional until plimsoll-contracts#279 fixes
// their layout. They stay in raw_events either way.
const (
	EventReportDisputed  = "report_disputed"
	EventDisputeResolved = "dispute_resolved"
	EventBondLocked      = "bond_locked"
	EventBondReleased    = "bond_released"
)

// ReportDisputed is a watcher freezing the report identified by SAC and AsOf
// until HoldUntilLedger. The event does not name the reporter who signed it.
type ReportDisputed struct {
	Meta
	SAC             string
	AsOf            time.Time
	Disputer        string
	HoldUntilLedger uint32
}

// DisputeResolved is the admin lifting a dispute before or after its hold ends.
type DisputeResolved struct {
	Meta
	SAC  string
	AsOf time.Time
}

// BondLocked is a disputer locking a bond against a dispute.
type BondLocked struct {
	Meta
	SAC      string
	AsOf     time.Time
	Disputer string
	Amount   *big.Int
}

// BondReleased is a dispute bond returned to the disputer or forfeited.
type BondReleased struct {
	Meta
	SAC       string
	AsOf      time.Time
	Disputer  string
	Amount    *big.Int
	Forfeited bool
}

// dispute decodes the two events above. The reporter registry raises an event
// that is also named report_disputed, keyed by a report id instead of an asset;
// it is a different event and is not tracked.
func (d *decoder) dispute(name string, meta Meta, value xdr.ScVal) (any, error) {
	if len(d.topics) > 1 && d.topics[1].Type != xdr.ScValTypeScvAddress {
		return nil, nil
	}
	sac := d.topicAddr(1)
	asOf, err := AsU64(d.topic(2))
	d.set(err)
	at := time.Unix(int64(asOf), 0).UTC()
	switch name {
	case EventDisputeResolved:
		return DisputeResolved{Meta: meta, SAC: sac, AsOf: at}, d.wrap(meta.ID, name)
	case EventBondLocked:
		f := d.fields(value)
		out := BondLocked{Meta: meta, SAC: sac, AsOf: at}
		out.Disputer = d.addr(f, "disputer")
		out.Amount = d.i128(f, "amount")
		return out, d.wrap(meta.ID, name)
	case EventBondReleased:
		f := d.fields(value)
		out := BondReleased{Meta: meta, SAC: sac, AsOf: at}
		out.Disputer = d.addr(f, "disputer")
		out.Amount = d.i128(f, "amount")
		out.Forfeited, err = optionalBool(f, "forfeited")
		d.set(err)
		return out, d.wrap(meta.ID, name)
	}
	f := d.fields(value)
	out := ReportDisputed{Meta: meta, SAC: sac, AsOf: at}
	out.Disputer = d.addr(f, "disputer")
	out.HoldUntilLedger = d.u32(f, "hold_until_ledger")
	return out, d.wrap(meta.ID, name)
}

// optionalBool treats a missing field and a void value as false.
func optionalBool(f map[string]xdr.ScVal, k string) (bool, error) {
	v, ok := f[k]
	if !ok || v.Type == xdr.ScValTypeScvVoid {
		return false, nil
	}
	return asBool(v)
}
