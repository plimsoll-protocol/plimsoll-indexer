package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/metrics"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// ErrChainMismatch means the chain RPC serves does not contain a ledger the
// index was built from. Ingestion stays paused while it is returned.
var ErrChainMismatch = errors.New("rpc serves a different chain than the one indexed")

// reorgConfirmAfter is how long a mismatch must last before it is acted on. A
// load balancer can send one request to a bad node; two checks this far apart
// agreeing is a chain that changed.
const reorgConfirmAfter = 10 * time.Second

// LedgerHashSource is the RPC surface reorg detection needs.
type LedgerHashSource interface {
	GetHealth(ctx context.Context) (protocol.GetHealthResponse, error)
	GetLedgers(ctx context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error)
}

type reorgStore interface {
	LedgerCheckpoints(ctx context.Context) ([]store.LedgerCheckpoint, error)
	SaveLedgerCheckpoint(ctx context.Context, c store.LedgerCheckpoint, keep uint32) error
	RollbackReorg(ctx context.Context, r store.Reorg) (store.RollbackResult, error)
}

// ReorgGuard runs ingestion passes and keeps the index on the chain RPC serves
// (#363).
//
// Stellar ledgers are final once closed, so the network does not reorganise
// the way a proof-of-work chain does. What does happen is that the chain
// behind an RPC URL changes: a testnet reset, or a node that was restored from
// the wrong archive. The ingest cursor means nothing on the new chain, and
// without this check the index silently becomes a mix of both.
//
// The guard stores the hash of the ledger each pass reached. Before a later
// pass it asks RPC for that ledger again. A different hash means everything
// after the newest checkpoint that still matches came from a chain that is
// gone, and it is rolled back in one transaction for the pass to read again.
//
// A rollback deletes data on RPC's word, so it needs the same mismatch on
// checks at least reorgConfirmAfter apart with no endpoint still serving the old hash, and it never
// goes further back than MaxDepth. Anything else pauses ingestion with an
// error and deletes nothing.
//
// Every ingest loop must share one guard: passes run one at a time, so no loop
// can write a page of the old chain after a rollback.
type ReorgGuard struct {
	// Sources are the RPC endpoints ingestion may read from, named by URLs.
	Sources []LedgerHashSource
	URLs    []string
	Store   reorgStore
	// MaxDepth is how many ledgers may be rolled back without an operator.
	MaxDepth uint32
	// Interval is how often the chain is checked while no events arrive. A
	// pass that stores events is always checked.
	Interval time.Duration
	Log      *slog.Logger
	Now      func() time.Time

	mu      sync.Mutex
	checked time.Time
	// unrecorded is set while events are stored that no checkpoint covers.
	unrecorded bool
	suspect    *mismatch
}

// mismatch is a checkpoint whose ledger now has another hash.
type mismatch struct {
	checkpoint store.LedgerCheckpoint
	hash       string
	source     int
	seen       time.Time
}

// Do runs one ingestion pass, which reports how many events it stored.
func (g *ReorgGuard) Do(ctx context.Context, pass func(context.Context) (int, error)) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	verified := false
	if g.suspect != nil || g.checked.IsZero() || g.Now().Sub(g.checked) >= g.Interval {
		var err error
		if verified, err = g.check(ctx); err != nil {
			return err
		}
	}
	stored, passErr := pass(ctx)
	// Pages commit one by one, so a failed pass may still have stored events.
	if stored > 0 {
		g.unrecorded = true
	}
	if g.unrecorded && !verified {
		var err error
		if verified, err = g.check(ctx); err != nil {
			return errors.Join(passErr, err)
		}
	}
	if verified {
		if err := g.record(ctx); err != nil {
			g.Log.Warn("could not record a ledger checkpoint; will retry", "err", err)
		}
	}
	return passErr
}

// check compares the newest checkpoint with every endpoint. It reports whether
// the checkpoint was confirmed, so a newer one may follow it. An error means
// ingestion must not continue; RPC being unreachable is not one, because
// nothing can be ingested then either.
func (g *ReorgGuard) check(ctx context.Context) (bool, error) {
	checkpoints, err := g.Store.LedgerCheckpoints(ctx)
	if err != nil {
		return false, fmt.Errorf("reorg check: %w", err)
	}
	if len(checkpoints) == 0 {
		g.settle()
		return true, nil
	}
	newest := checkpoints[0]

	var found *mismatch
	matched := -1
	confirmed, aged := false, false
	for i, src := range g.Sources {
		health, err := src.GetHealth(ctx)
		if err != nil {
			g.Log.Warn("reorg check: endpoint unavailable", "endpoint", g.name(i), "err", err)
			continue
		}
		if health.OldestLedger > newest.Ledger {
			// RPC no longer serves anything the index was checked against.
			aged = true
			continue
		}
		// An endpoint a little behind is compared at an older checkpoint.
		at, ok := newestUpTo(checkpoints, health)
		if !ok {
			if newest.Ledger > health.LatestLedger && newest.Ledger-health.LatestLedger > g.MaxDepth {
				return false, g.pause(fmt.Errorf(
					"%w: %s is at ledger %d but ledger %d is already indexed; if the network was reset, start again with an empty database",
					ErrChainMismatch, g.name(i), health.LatestLedger, newest.Ledger))
			}
			continue
		}
		info, err := ledgerAt(ctx, src, at.Ledger)
		if err != nil {
			g.Log.Warn("reorg check: could not read a ledger", "endpoint", g.name(i), "ledger", at.Ledger, "err", err)
			continue
		}
		if info.Hash == at.Hash {
			matched = i
			confirmed = confirmed || at.Ledger == newest.Ledger
			continue
		}
		if found == nil {
			found = &mismatch{checkpoint: at, hash: info.Hash, source: i}
		} else if found.checkpoint.Ledger == at.Ledger && found.hash != info.Hash {
			return false, g.pause(fmt.Errorf("%w: %s and %s disagree about ledger %d",
				ErrChainMismatch, g.name(found.source), g.name(i), at.Ledger))
		}
	}

	switch {
	case found == nil:
		if matched < 0 && !aged {
			return false, nil // No endpoint could answer.
		}
		g.settle()
		return confirmed || matched < 0, nil
	case matched >= 0:
		return false, g.pause(fmt.Errorf(
			"%w: %s has another hash for ledger %d, but %s still has the indexed chain; remove the endpoint that is wrong",
			ErrChainMismatch, g.name(found.source), found.checkpoint.Ledger, g.name(matched)))
	}

	same := g.suspect != nil && g.suspect.checkpoint.Ledger == found.checkpoint.Ledger && g.suspect.hash == found.hash
	if !same {
		found.seen = g.Now()
		g.suspect = found
	}
	if g.Now().Sub(g.suspect.seen) < reorgConfirmAfter {
		return false, g.pause(fmt.Errorf("%w: ledger %d was %s and is now %s; checking again before rolling back",
			ErrChainMismatch, found.checkpoint.Ledger, found.checkpoint.Hash, found.hash))
	}
	if err := g.rollBack(ctx, found, checkpoints); err != nil {
		return false, err
	}
	g.settle()
	return true, nil
}

// rollBack undoes everything after the newest checkpoint the chain still has.
func (g *ReorgGuard) rollBack(ctx context.Context, m *mismatch, checkpoints []store.LedgerCheckpoint) error {
	src := g.Sources[m.source]
	health, err := src.GetHealth(ctx)
	if err != nil {
		return g.pause(fmt.Errorf("%w: find the common ledger: %w", ErrChainMismatch, err))
	}
	// Once one ledger matches, so does every ledger before it, so the newest
	// matching checkpoint is found by bisection.
	var older []store.LedgerCheckpoint
	for _, c := range checkpoints {
		if c.Ledger < m.checkpoint.Ledger && c.Ledger >= health.OldestLedger {
			older = append(older, c)
		}
	}
	lo, hi := 0, len(older)
	for lo < hi {
		mid := (lo + hi) / 2
		info, err := ledgerAt(ctx, src, older[mid].Ledger)
		if err != nil {
			return g.pause(fmt.Errorf("%w: find the common ledger: %w", ErrChainMismatch, err))
		}
		if info.Hash == older[mid].Hash {
			hi = mid
		} else {
			lo = mid + 1
		}
	}
	// Measured from the newest checkpoint, which is how far the index goes.
	if lo == len(older) || checkpoints[0].Ledger-older[lo].Ledger > g.MaxDepth {
		return g.pause(fmt.Errorf(
			"%w: no common ledger within %d ledgers of %d, so nothing was rolled back; if the network was reset, start again with an empty database",
			ErrChainMismatch, g.MaxDepth, checkpoints[0].Ledger))
	}

	ancestor := older[lo]
	result, err := g.Store.RollbackReorg(ctx, store.Reorg{Ancestor: ancestor, Checkpoint: m.checkpoint, NewHash: m.hash})
	if errors.Is(err, store.ErrCheckpointChanged) {
		g.suspect = nil
		return fmt.Errorf("reorg already handled by another instance: %w", err)
	}
	if err != nil {
		return g.pause(fmt.Errorf("roll back to ledger %d: %w", ancestor.Ledger, err))
	}
	depth := checkpoints[0].Ledger - ancestor.Ledger
	metrics.ReorgsTotal.Inc()
	metrics.ReorgDepthLedgers.Set(float64(depth))
	g.Log.Warn("chain reorganization: rolled back",
		"common_ledger", ancestor.Ledger, "depth", depth,
		"ledger", m.checkpoint.Ledger, "old_hash", m.checkpoint.Hash, "new_hash", m.hash,
		"raw_events", result.RawEvents, "assets", result.Assets,
		"supply_snapshots", result.SupplySnapshots, "reserve_reports", result.ReserveReports)
	return nil
}

// record stores the hash of the ledger the pass reached, from the first
// endpoint that answers.
func (g *ReorgGuard) record(ctx context.Context) error {
	var errs []error
	for i, src := range g.Sources {
		health, err := src.GetHealth(ctx)
		if err == nil {
			var info protocol.LedgerInfo
			if info, err = ledgerAt(ctx, src, health.LatestLedger); err == nil {
				if err := g.Store.SaveLedgerCheckpoint(ctx, store.LedgerCheckpoint{
					Ledger:   info.Sequence,
					Hash:     info.Hash,
					ClosedAt: time.Unix(info.LedgerCloseTime, 0).UTC(),
				}, g.MaxDepth); err != nil {
					return err
				}
				g.unrecorded = false
				return nil
			}
		}
		errs = append(errs, fmt.Errorf("%s: %w", g.name(i), err))
	}
	return errors.Join(errs...)
}

// settle records that the index and the chain agree.
func (g *ReorgGuard) settle() {
	g.suspect = nil
	g.checked = g.Now()
	metrics.ReorgIngestPaused.Set(0)
}

// pause makes the next pass check again, and returns err.
func (g *ReorgGuard) pause(err error) error {
	g.checked = time.Time{}
	metrics.ReorgIngestPaused.Set(1)
	return err
}

func (g *ReorgGuard) name(i int) string {
	if i < len(g.URLs) && g.URLs[i] != "" {
		return g.URLs[i]
	}
	return fmt.Sprintf("endpoint-%d", i)
}

// newestUpTo returns the newest checkpoint within the ledgers health covers.
func newestUpTo(checkpoints []store.LedgerCheckpoint, health protocol.GetHealthResponse) (store.LedgerCheckpoint, bool) {
	for _, c := range checkpoints {
		if c.Ledger <= health.LatestLedger {
			return c, c.Ledger >= health.OldestLedger
		}
	}
	return store.LedgerCheckpoint{}, false
}

func ledgerAt(ctx context.Context, src LedgerHashSource, seq uint32) (protocol.LedgerInfo, error) {
	resp, err := src.GetLedgers(ctx, protocol.GetLedgersRequest{
		StartLedger: seq,
		Pagination:  &protocol.LedgerPaginationOptions{Limit: 1},
	})
	if err != nil {
		return protocol.LedgerInfo{}, fmt.Errorf("getLedgers %d: %w", seq, err)
	}
	if len(resp.Ledgers) == 0 || resp.Ledgers[0].Sequence != seq || resp.Ledgers[0].Hash == "" {
		return protocol.LedgerInfo{}, fmt.Errorf("getLedgers %d: rpc did not return that ledger", seq)
	}
	return resp.Ledgers[0], nil
}
