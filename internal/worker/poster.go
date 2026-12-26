package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"github.com/stellar/go-stellar-sdk/xdr"
	"go.opentelemetry.io/otel"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/horizon"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// contracts is the contract surface the poster needs.
type contracts interface {
	Read(ctx context.Context, contractID, fn string, args []xdr.ScVal) (xdr.ScVal, error)
	Invoke(ctx context.Context, contractID, fn string, args []xdr.ScVal) (soroban.Result, error)
	Address() string
}

// supplySource is the Horizon surface the poster needs.
type supplySource interface {
	Supply(ctx context.Context, code, issuer string) (horizon.Breakdown, error)
}

// accountBalance is used to check the poster account's XLM reserve before posting.
type accountBalance interface {
	NativeBalance(ctx context.Context, address string) (int64, error)
}

// postLocker acquires a distributed lock so only one poster instance posts at a
// time. The returned function releases the lock.
type postLocker interface {
	TryPostLock(ctx context.Context) (func(), error)
}

// breakdownStore is the storage surface the poster needs.
type breakdownStore interface {
	ListAssets(ctx context.Context) ([]coverage.Asset, error)
	HasBreakdown(ctx context.Context, hash string) (bool, error)
	SaveBreakdown(ctx context.Context, hash, sac string, body []byte) error
	ConfirmBreakdown(ctx context.Context, hash string) error
	DeleteUnconfirmedBreakdowns(ctx context.Context, olderThan time.Duration) (int64, error)
}

// DefaultBreakdownGrace is how long a breakdown whose post was never confirmed
// is kept before it is deleted, when Poster.BreakdownGrace is zero. It is far
// longer than a transaction can stay pending, so a post that did land has
// been confirmed (by the poster reading the ledger back, by ingestion or by
// the reconciler) long before its breakdown could be deleted.
const DefaultBreakdownGrace = 24 * time.Hour

type latestLedger interface {
	GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error)
}

type posterMetrics interface {
	SupplyPostAttempted()
	SupplyPostSucceeded()
	SupplyPostFailed()
	RecordLastSupplyPost(assetSAC string, at time.Time)
}

// Poster computes each listed asset's supply from Horizon and posts it to the
// coverage ledger when it changed, or when the last post is older than
// RepostAfter (so is_covered freshness checks keep passing).
//
// What counts as the last post is read from the coverage ledger itself, not
// from this indexer's tables. Those are filled by event ingestion, and when
// ingestion stalled the poster could not see its own posts land, so it
// reposted every tick for nine days and paid a fee each time.
type Poster struct {
	Horizon supplySource
	// HorizonCheck is a second, independent Horizon the supply is compared
	// against before it is signed. Nil disables the comparison.
	HorizonCheck supplySource
	RPC          latestLedger
	Invoker      contracts
	Store        breakdownStore
	LedgerID     string
	RepostAfter  time.Duration
	// DecimalCheck, when true, compares a new supply figure with the previous
	// on-chain snapshot and logs a warning when they differ by more than six
	// orders of magnitude. Supply is usually a slow-moving figure, so a jump
	// that large is much more likely to be a decimals mistake than a real
	// change; the snapshot is still posted, because the indexer is not the
	// authority on which figure is right.
	DecimalCheck bool
	Log          *slog.Logger
	Now          func() time.Time
	Metrics      posterMetrics

	// BalanceChecker, when non-nil, is queried at the start of every Run tick.
	// If the poster's native XLM balance is below LowBalanceStroops a warning
	// is logged but posting continues. This is advisory-only: the poster does
	// not stop when the balance is low.
	BalanceChecker    accountBalance
	LowBalanceStroops int64

	// Lock, when non-nil, is acquired at the start of each Run tick. If the
	// lock cannot be acquired (another instance already holds it) Run logs at
	// Info and returns nil. This prevents duplicate posts when multiple
	// instances run against the same database.
	Lock postLocker

	// BreakdownGrace is how long an unconfirmed breakdown is kept before Run
	// deletes it. Zero means DefaultBreakdownGrace.
	BreakdownGrace time.Duration

	// MaxPostsPerBatch is how many asset snapshots one transaction may carry
	// through the coverage ledger's `post_supply_many` (#275). 0 or 1 posts
	// each asset in its own transaction, which is the behaviour before this
	// field and the only one a ledger without that entry point supports.
	//
	// A Soroban transaction carries exactly one InvokeHostFunction operation,
	// so grouping posts is not something the client can do on its own: the
	// saving comes entirely from the contract taking several snapshots in one
	// call. If a batch is refused for any reason — including a ledger that
	// does not have the entry point at all — Run posts that batch's assets
	// individually instead, so enabling this can delay a tick but never costs
	// a snapshot.
	MaxPostsPerBatch int
	// sleep overrides waiting for the RPC to catch up; nil means time.Sleep.
	sleep func(time.Duration)
}

// errSupplyDisagreement stops a post when two Horizons report different totals
// for the same ledger. The figure this indexer signs is the one thing it
// asserts on its own authority, so a second source disagreeing about it is
// reason to publish nothing rather than pick a side.
var errSupplyDisagreement = errors.New("horizons disagree about supply at the same ledger")

// decimalMismatchFactor is six orders of magnitude. A supply figure that moves
// by more than this between snapshots almost always means the asset's decimals
// were applied on the wrong side, not that the asset's supply really changed.
const decimalMismatchFactor = 1_000_000

// warnOnDecimalMismatch logs a warning when previous and current differ by more
// than six orders of magnitude in either direction. Zero is skipped: a new or
// emptied asset has no ratio to compare, and treating "0 to something" as a
// decimal shift would warn on every asset's first snapshot.
func (p *Poster) warnOnDecimalMismatch(code, issuer, sac string, previous *big.Int, previousLedger uint32, current *big.Int, currentLedger uint32) {
	if !p.DecimalCheck || previous == nil || current == nil || previous.Sign() <= 0 || current.Sign() <= 0 {
		return
	}
	factor := big.NewInt(decimalMismatchFactor)
	var shifted bool
	if current.Cmp(previous) >= 0 {
		shifted = new(big.Int).Mul(previous, factor).Cmp(current) < 0
	} else {
		shifted = new(big.Int).Mul(current, factor).Cmp(previous) < 0
	}
	if !shifted {
		return
	}
	p.Log.Warn("supply changed by more than six orders of magnitude; check the asset's decimals",
		"code", code,
		"issuer", issuer,
		"sac", sac,
		"previous_amount", previous.String(),
		"new_amount", current.String(),
		"previous_ledger", previousLedger,
		"at_ledger", currentLedger)
}

// errSupplyLedgerAhead means Horizon served balances at a ledger the RPC has not
// reached yet. The snapshot cannot be labelled honestly this tick: the contract
// rejects a ledger from the future, and relabelling the breakdown to the RPC's
// head would publish balances under a ledger they were not read at, changing
// the hash everyone recomputes against.
var errSupplyLedgerAhead = errors.New("horizon supply is ahead of the rpc ledger")

// ledgerWaitAttempts and ledgerWaitInterval bound how long a post waits for the
// RPC to catch up to the ledger Horizon served the balances at. A Soroban RPC
// usually trails Horizon by a ledger or two.
const (
	ledgerWaitAttempts = 4
	ledgerWaitInterval = 2 * time.Second
)

// crossCheck compares a breakdown against the second Horizon.
//
// Two honest Horizons at the same ledger must report the same total, so that is
// the comparison worth making: disagreement there is disagreement about a fact.
// At different ledgers they may legitimately differ because supply moved in
// between, which is not evidence of anything, so a skew is retried once and
// then reported rather than treated as a lie. Refusing to post on skew alone
// would stall a fast-moving asset indefinitely, which would be a worse failure
// than the one being guarded against.
func (p *Poster) crossCheck(ctx context.Context, b horizon.Breakdown, code, issuer string) error {
	if p.HorizonCheck == nil {
		return nil
	}
	for attempt := 1; ; attempt++ {
		other, err := p.HorizonCheck.Supply(ctx, code, issuer)
		if err != nil {
			// The check Horizon being unreachable says nothing about the figure.
			// Failing the post over it would hand any third party the power to
			// stop this indexer.
			p.Log.Warn("supply cross-check unavailable", "code", code, "err", err)
			return nil
		}
		agree := b.Total == other.Total
		if agree {
			p.Log.Debug("supply cross-checked", "code", code, "total", b.Total,
				"ledger", b.Ledger, "check_ledger", other.Ledger)
			return nil
		}
		if b.Ledger == other.Ledger {
			p.Log.Error("horizons disagree about supply", "code", code, "issuer", issuer,
				"total", b.Total, "check_total", other.Total,
				"ledger", b.Ledger, "check_ledger", other.Ledger)
			return errSupplyDisagreement
		}
		if attempt == crossCheckAttempts {
			p.Log.Warn("supply not cross-checked: horizons are at different ledgers",
				"code", code, "total", b.Total, "check_total", other.Total,
				"ledger", b.Ledger, "check_ledger", other.Ledger)
			return nil
		}
	}
}

// crossCheckAttempts is how many times the second Horizon is asked before a
// ledger skew is accepted as unverifiable. Ledgers close about every five
// seconds, so a second look is often enough for the two to line up.
const crossCheckAttempts = 2

func (p *Poster) Run(ctx context.Context) (spanErr error) {
	ctx, span := otel.Tracer("plimsoll-indexer/worker").Start(ctx, "poster.run")
	defer func() { finishWorkerSpan(span, spanErr) }()

	if p.Lock != nil {
		unlock, err := p.Lock.TryPostLock(ctx)
		if errors.Is(err, store.ErrLockNotAcquired) {
			p.Log.Info("poster lock held by another instance; skipping this tick")
			return nil
		}
		if err != nil {
			return fmt.Errorf("poster lock: %w", err)
		}
		defer unlock()
	}

	p.checkBalance(ctx)

	assets, err := p.Store.ListAssets(ctx)
	if err != nil {
		return fmt.Errorf("list assets: %w", err)
	}
	var errs []error

	// Decide every asset's post before signing any of them, so the ones that
	// need posting can share a transaction (#275). Planning an asset reads
	// Horizon and the chain and may save a breakdown, but signs nothing.
	planned := make([]*plannedPost, 0, len(assets))
	for _, a := range assets {
		post, err := p.plan(ctx, a.SAC, a.Code, a.Issuer)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s:%s: %w", a.Code, a.Issuer, err))
			continue
		}
		if post != nil {
			planned = append(planned, post)
		}
	}
	errs = append(errs, p.submit(ctx, planned)...)

	if err := p.pruneBreakdowns(ctx); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// submit signs the planned posts, grouped into `post_supply_many` calls when
// batching is on and there is more than one to send (#275).
//
// A batch that is refused falls back to posting its assets one at a time. That
// is what makes batching safe to switch on against a coverage ledger that may
// not have the entry point: the first tick wastes one simulation and then
// posts exactly as it always did.
func (p *Poster) submit(ctx context.Context, planned []*plannedPost) []error {
	size := p.MaxPostsPerBatch
	if size <= 1 || len(planned) < 2 {
		return p.postEach(ctx, planned)
	}
	var errs []error
	for start := 0; start < len(planned); start += size {
		end := min(start+size, len(planned))
		batch := planned[start:end]
		if len(batch) == 1 {
			errs = append(errs, p.postEach(ctx, batch)...)
			continue
		}
		if err := p.postBatch(ctx, batch); err != nil {
			p.Log.Warn("batched supply post failed; posting these assets individually",
				"assets", len(batch), "err", err)
			errs = append(errs, p.postEach(ctx, batch)...)
		}
	}
	return errs
}

// postEach signs one transaction per planned post.
func (p *Poster) postEach(ctx context.Context, planned []*plannedPost) []error {
	var errs []error
	for _, post := range planned {
		if err := p.postPlanned(ctx, post); err != nil {
			errs = append(errs, fmt.Errorf("%s:%s: %w", post.code, post.issuer, err))
		}
	}
	return errs
}

// pruneBreakdowns deletes the breakdowns of posts that never reached the
// chain once they are older than the grace period. They are already not
// served; this keeps them from piling up.
func (p *Poster) pruneBreakdowns(ctx context.Context) error {
	grace := p.BreakdownGrace
	if grace <= 0 {
		grace = DefaultBreakdownGrace
	}
	n, err := p.Store.DeleteUnconfirmedBreakdowns(ctx, grace)
	if err != nil {
		return fmt.Errorf("prune breakdowns: %w", err)
	}
	if n > 0 {
		p.Log.Info("deleted breakdowns whose post never reached the chain", "count", n, "older_than", grace)
	}
	return nil
}

// plannedPost is one asset's snapshot, decided and saved but not yet signed.
type plannedPost struct {
	sac, code, issuer string
	breakdown         horizon.Breakdown
	// hash is the breakdown's hash, already saved and awaiting confirmation.
	hash string
}

// plan decides whether sac needs a new snapshot and prepares it, returning nil
// when the chain is already up to date. Everything that can fail before a
// signature happens here: reading Horizon, comparing with the chain, waiting
// for the RPC, cross-checking and saving the breakdown.
func (p *Poster) plan(ctx context.Context, sac, code, issuer string) (*plannedPost, error) {
	b, err := p.Horizon.Supply(ctx, code, issuer)
	zeroSupply := errors.Is(err, horizon.ErrAssetNotFound)
	if zeroSupply {
		// No trustlines exist yet. The contract defines zero circulating supply
		// as u32::MAX bps (fully covered), so post a zero snapshot rather than
		// leaving the asset as 'unknown'. REPOST_AFTER still applies.
		b = zeroBreakdown(code, issuer)
	} else if err != nil {
		return nil, err
	}

	unauthorized, err := horizon.ParseAmount(b.Unauthorized)
	if err != nil {
		return nil, fmt.Errorf("parse unauthorized supply: %w", err)
	}
	if unauthorized.Sign() > 0 {
		p.Log.Warn("asset has unauthorized balances; skipping supply post",
			"code", code, "issuer", issuer, "sac", sac, "unauthorized_amount", unauthorized.String())
		return nil, nil
	}

	// The ledger in the breakdown is the one Horizon read the balances at. It
	// is never rewritten to the RPC's head: that would label one ledger's
	// balances with another's number, and the label is hashed and posted on
	// chain. A zero breakdown has no balances to label, so it takes the chain
	// head explicitly instead.
	if zeroSupply {
		rpcLatest, err := p.RPC.GetLatestLedger(ctx)
		if err != nil {
			return nil, fmt.Errorf("getLatestLedger: %w", err)
		}
		b.Ledger = rpcLatest.Sequence
	}

	last, err := p.onChainSupply(ctx, sac)
	if err != nil {
		return nil, err
	}
	if last != nil && p.Metrics != nil {
		p.Metrics.RecordLastSupplyPost(sac, last.Timestamp)
	}
	if last != nil {
		unchanged := last.Amount.Cmp(b.TotalInt()) == 0
		recent := p.Now().Sub(last.Timestamp) < p.RepostAfter
		// A snapshot whose breakdown this instance cannot serve (e.g. posted by
		// another instance) is unverifiable, so replace it with one we can.
		servable, err := p.Store.HasBreakdown(ctx, last.BreakdownHash)
		if err != nil {
			return nil, err
		}
		if servable {
			// The ledger holds this hash, so the breakdown backs a real
			// snapshot even if the post looked like it failed or ingestion has
			// not seen its event yet.
			if err := p.Store.ConfirmBreakdown(ctx, last.BreakdownHash); err != nil {
				return nil, err
			}
		}
		if unchanged && recent && servable {
			return nil, nil
		}
		if b.Ledger <= last.Ledger {
			return nil, nil // chain has not advanced past the posted snapshot yet.
		}
		p.warnOnDecimalMismatch(code, issuer, sac, last.Amount, last.Ledger, b.TotalInt(), b.Ledger)
	}

	// The snapshot is about to be signed, so the chain has to have reached the
	// ledger it is labelled with. This waits for the RPC rather than rewriting
	// the label.
	if !zeroSupply {
		if err := p.waitForLedger(ctx, b.Ledger); err != nil {
			return nil, err
		}
	}

	// Cross-check only makes sense when there is real supply to verify; a zero
	// snapshot has nothing a second Horizon can confirm or deny.
	if !zeroSupply {
		if err := p.crossCheck(ctx, b, code, issuer); err != nil {
			return nil, err
		}
	}

	// Saved before posting, so the hash on chain always has a body here. It
	// stays unconfirmed, and is not served, until the post is known to have
	// landed.
	hash := b.Hash()
	if err := p.Store.SaveBreakdown(ctx, hash, sac, b.Canonical()); err != nil {
		return nil, fmt.Errorf("save breakdown: %w", err)
	}

	return &plannedPost{sac: sac, code: code, issuer: issuer, breakdown: b, hash: hash}, nil
}

// supplyArgs are one snapshot's `post_supply` arguments after the poster.
func (post *plannedPost) supplyArgs() ([]xdr.ScVal, error) {
	sacVal, err := soroban.AddressVal(post.sac)
	if err != nil {
		return nil, err
	}
	amountVal, err := soroban.I128Val(post.breakdown.TotalInt())
	if err != nil {
		return nil, err
	}
	hashVal, err := soroban.BytesN32Val(post.hash)
	if err != nil {
		return nil, err
	}
	return []xdr.ScVal{sacVal, amountVal, soroban.U32Val(post.breakdown.Ledger), hashVal}, nil
}

// postPlanned signs one snapshot with `post_supply`.
func (p *Poster) postPlanned(ctx context.Context, post *plannedPost) error {
	posterVal, err := soroban.AddressVal(p.Invoker.Address())
	if err != nil {
		return err
	}
	rest, err := post.supplyArgs()
	if err != nil {
		return err
	}
	args := append([]xdr.ScVal{posterVal}, rest...)
	if p.Metrics != nil {
		p.Metrics.SupplyPostAttempted()
	}
	res, err := p.Invoker.Invoke(ctx, p.LedgerID, "post_supply", args)
	if err != nil {
		// The breakdown stays unconfirmed. If the transaction landed after all,
		// the next tick reads its hash back from the ledger and confirms it;
		// otherwise pruneBreakdowns deletes it after the grace period.
		if p.Metrics != nil {
			p.Metrics.SupplyPostFailed()
		}
		return fmt.Errorf("post_supply: %w", err)
	}
	if p.Metrics != nil {
		p.Metrics.SupplyPostSucceeded()
		p.Metrics.RecordLastSupplyPost(post.sac, p.Now())
	}
	if err := p.Store.ConfirmBreakdown(ctx, post.hash); err != nil {
		return fmt.Errorf("posted supply in %s but could not confirm its breakdown: %w", res.TxHash, err)
	}
	p.Log.Info("posted supply", "code", post.code, "amount", post.breakdown.Total,
		"at_ledger", post.breakdown.Ledger, "tx", res.TxHash)
	return nil
}

// postBatch signs several snapshots in one transaction with the coverage
// ledger's `post_supply_many(poster, Vec<SupplyPost>)` (#275).
//
// Every snapshot in the call either lands or none does, which is what makes
// the fallback in submit safe to retry one at a time: a refused batch has
// posted nothing. Each entry is the struct `post_supply` takes field for
// field — sac, amount, ledger, breakdown_hash — so the two entry points agree
// on what a snapshot is.
func (p *Poster) postBatch(ctx context.Context, batch []*plannedPost) error {
	posterVal, err := soroban.AddressVal(p.Invoker.Address())
	if err != nil {
		return err
	}
	entries := make([]xdr.ScVal, 0, len(batch))
	for _, post := range batch {
		args, err := post.supplyArgs()
		if err != nil {
			return err
		}
		entry, err := soroban.StructVal(map[string]xdr.ScVal{
			"sac":            args[0],
			"amount":         args[1],
			"ledger":         args[2],
			"breakdown_hash": args[3],
		})
		if err != nil {
			return err
		}
		entries = append(entries, entry)
	}
	if p.Metrics != nil {
		for range batch {
			p.Metrics.SupplyPostAttempted()
		}
	}
	res, err := p.Invoker.Invoke(ctx, p.LedgerID, "post_supply_many",
		[]xdr.ScVal{posterVal, soroban.VecVal(entries)})
	if err != nil {
		// Nothing landed, so every breakdown in the batch stays unconfirmed
		// and the caller may post them individually.
		if p.Metrics != nil {
			for range batch {
				p.Metrics.SupplyPostFailed()
			}
		}
		return fmt.Errorf("post_supply_many (%d assets): %w", len(batch), err)
	}
	var errs []error
	for _, post := range batch {
		if p.Metrics != nil {
			p.Metrics.SupplyPostSucceeded()
			p.Metrics.RecordLastSupplyPost(post.sac, p.Now())
		}
		if err := p.Store.ConfirmBreakdown(ctx, post.hash); err != nil {
			errs = append(errs, fmt.Errorf("posted supply for %s in %s but could not confirm its breakdown: %w",
				post.code, res.TxHash, err))
		}
	}
	codes := make([]string, 0, len(batch))
	for _, post := range batch {
		codes = append(codes, post.code)
	}
	p.Log.Info("posted supply in one transaction", "assets", codes, "tx", res.TxHash)
	return errors.Join(errs...)
}

// waitForLedger blocks until the RPC's latest ledger is at least want, up to
// ledgerWaitAttempts tries. Horizon can be a little ahead of the RPC, so a
// short wait usually resolves the skew without touching the snapshot's label.
func (p *Poster) waitForLedger(ctx context.Context, want uint32) error {
	var latest uint32
	for attempt := 1; ; attempt++ {
		resp, err := p.RPC.GetLatestLedger(ctx)
		if err != nil {
			return fmt.Errorf("getLatestLedger: %w", err)
		}
		latest = resp.Sequence
		if latest >= want {
			return nil
		}
		if attempt == ledgerWaitAttempts {
			return fmt.Errorf("rpc at ledger %d, supply read at ledger %d: %w",
				latest, want, errSupplyLedgerAhead)
		}
		p.pause(ledgerWaitInterval)
	}
}

// pause sleeps between RPC polls, and is a field so tests do not wait.
func (p *Poster) pause(d time.Duration) {
	if p.sleep != nil {
		p.sleep(d)
		return
	}
	time.Sleep(d)
}

// checkBalance logs a warning when the poster account's XLM balance is below
// the configured threshold. Errors are logged and ignored: a Horizon hiccup
// must not stop posting.
func (p *Poster) checkBalance(ctx context.Context) {
	if p.BalanceChecker == nil || p.LowBalanceStroops <= 0 {
		return
	}
	addr := p.Invoker.Address()
	bal, err := p.BalanceChecker.NativeBalance(ctx, addr)
	if err != nil {
		p.Log.Warn("could not read poster account balance", "account", addr, "err", err)
		return
	}
	if bal < p.LowBalanceStroops {
		p.Log.Warn("poster account XLM balance is low; top it up to keep posting",
			"account", addr,
			"balance_stroops", bal,
			"threshold_stroops", p.LowBalanceStroops)
	}
}

// zeroBreakdown builds an all-zero supply breakdown for an asset that Horizon
// has no record of (no trustlines created yet, or all trustlines removed).
func zeroBreakdown(code, issuer string) horizon.Breakdown {
	return horizon.Breakdown{
		Asset:                           code + ":" + issuer,
		Authorized:                      "0",
		AuthorizedToMaintainLiabilities: "0",
		Unauthorized:                    "0",
		ClaimableBalances:               "0",
		LiquidityPools:                  "0",
		Contracts:                       "0",
		Total:                           "0",
	}
}

// onChainSupply reads the snapshot the coverage ledger currently holds for sac.
func (p *Poster) onChainSupply(ctx context.Context, sac string) (*soroban.SupplyState, error) {
	sacVal, err := soroban.AddressVal(sac)
	if err != nil {
		return nil, err
	}
	res, err := p.Invoker.Read(ctx, p.LedgerID, "get_supply", []xdr.ScVal{sacVal})
	if err != nil {
		return nil, fmt.Errorf("get_supply: %w", err)
	}
	state, err := soroban.DecodeSupplyState(res)
	if err != nil {
		return nil, fmt.Errorf("decode get_supply: %w", err)
	}
	return state, nil
}
