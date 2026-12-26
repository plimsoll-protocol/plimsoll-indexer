package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// fakeChain serves ledgers oldest..latest. From forkAt on, hashes carry the
// name of the fork, as they would on another chain.
type fakeChain struct {
	oldest, latest uint32
	forkAt         uint32
	fork           string
	err            error
	reads          int
}

func (c *fakeChain) hash(seq uint32) string {
	if c.fork != "" && seq >= c.forkAt {
		return fmt.Sprintf("%s-%d", c.fork, seq)
	}
	return fmt.Sprintf("main-%d", seq)
}

func (c *fakeChain) GetHealth(context.Context) (protocol.GetHealthResponse, error) {
	return protocol.GetHealthResponse{Status: "healthy", OldestLedger: c.oldest, LatestLedger: c.latest}, c.err
}

func (c *fakeChain) GetLedgers(_ context.Context, req protocol.GetLedgersRequest) (protocol.GetLedgersResponse, error) {
	c.reads++
	if c.err != nil {
		return protocol.GetLedgersResponse{}, c.err
	}
	if req.StartLedger < c.oldest || req.StartLedger > c.latest {
		return protocol.GetLedgersResponse{}, errors.New("start ledger must be between the oldest and the latest ledger")
	}
	return protocol.GetLedgersResponse{Ledgers: []protocol.LedgerInfo{{
		Sequence: req.StartLedger, Hash: c.hash(req.StartLedger), LedgerCloseTime: int64(req.StartLedger) * 5,
	}}}, nil
}

type fakeReorgStore struct {
	checkpoints []store.LedgerCheckpoint // newest first
	rollbacks   []store.Reorg
	err         error
}

func (s *fakeReorgStore) LedgerCheckpoints(context.Context) ([]store.LedgerCheckpoint, error) {
	return append([]store.LedgerCheckpoint(nil), s.checkpoints...), nil
}

func (s *fakeReorgStore) SaveLedgerCheckpoint(_ context.Context, c store.LedgerCheckpoint, _ uint32) error {
	if len(s.checkpoints) == 0 || c.Ledger > s.checkpoints[0].Ledger {
		s.checkpoints = append([]store.LedgerCheckpoint{c}, s.checkpoints...)
	}
	return nil
}

func (s *fakeReorgStore) RollbackReorg(_ context.Context, r store.Reorg) (store.RollbackResult, error) {
	if s.err != nil {
		return store.RollbackResult{}, s.err
	}
	s.rollbacks = append(s.rollbacks, r)
	for len(s.checkpoints) > 0 && s.checkpoints[0].Ledger > r.Ancestor.Ledger {
		s.checkpoints = s.checkpoints[1:]
	}
	return store.RollbackResult{}, nil
}

type guardRig struct {
	*ReorgGuard
	db     *fakeReorgStore
	now    time.Time
	passes int
}

func newGuard(chains ...*fakeChain) *guardRig {
	rig := &guardRig{db: &fakeReorgStore{}, now: time.Unix(1_797_000_000, 0)}
	rig.ReorgGuard = &ReorgGuard{
		Store:    rig.db,
		MaxDepth: 100,
		Interval: time.Minute,
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:      func() time.Time { return rig.now },
	}
	for _, c := range chains {
		rig.Sources = append(rig.Sources, c)
	}
	return rig
}

// tick runs a pass that stores the given number of events, d after the last.
func (r *guardRig) tick(d time.Duration, stored int) error {
	r.now = r.now.Add(d)
	return r.Do(context.Background(), func(context.Context) (int, error) {
		r.passes++
		return stored, nil
	})
}

// indexTo advances the chain through ledgers, recording a checkpoint at each.
func (r *guardRig) indexTo(t *testing.T, c *fakeChain, ledgers ...uint32) {
	t.Helper()
	for _, l := range ledgers {
		c.latest = l
		if err := r.tick(time.Second, 1); err != nil {
			t.Fatalf("index to %d: %v", l, err)
		}
	}
	if got := r.db.checkpoints[0].Ledger; got != ledgers[len(ledgers)-1] {
		t.Fatalf("newest checkpoint = %d", got)
	}
}

func TestReorgRollsBackToTheNewestCommonLedger(t *testing.T) {
	chain := &fakeChain{oldest: 1}
	g := newGuard(chain)
	g.indexTo(t, chain, 100, 110, 120, 130, 140)

	chain.fork, chain.forkAt, chain.latest = "fork", 125, 145
	passes := g.passes
	// Stored events are checked in the same tick, whatever the interval, and
	// the mismatch alone deletes nothing.
	if err := g.tick(time.Second, 1); !errors.Is(err, ErrChainMismatch) {
		t.Fatalf("first mismatch: %v", err)
	}
	if err := g.tick(time.Second, 1); !errors.Is(err, ErrChainMismatch) || len(g.db.rollbacks) != 0 {
		t.Fatalf("a mismatch seen twice within a second: err=%v rollbacks=%d", err, len(g.db.rollbacks))
	}
	if g.passes != passes+1 {
		t.Fatalf("ingestion ran %d more times while the chain was in doubt", g.passes-passes-1)
	}

	if err := g.tick(reorgConfirmAfter, 1); err != nil {
		t.Fatalf("confirmed reorg: %v", err)
	}
	if len(g.db.rollbacks) != 1 {
		t.Fatalf("rollbacks = %d", len(g.db.rollbacks))
	}
	r := g.db.rollbacks[0]
	if r.Ancestor.Ledger != 120 || r.Checkpoint.Ledger != 140 || r.Checkpoint.Hash != "main-140" || r.NewHash != "fork-140" {
		t.Fatalf("reorg = %+v", r)
	}
	if !r.Ancestor.ClosedAt.Equal(time.Unix(600, 0)) {
		t.Errorf("ancestor closed at %s", r.Ancestor.ClosedAt)
	}
	// The pass ran again and the new chain is recorded.
	if g.passes != passes+2 || g.db.checkpoints[0].Hash != "fork-145" {
		t.Fatalf("passes=%d newest=%+v", g.passes-passes, g.db.checkpoints[0])
	}
	if err := g.tick(time.Minute, 0); err != nil {
		t.Fatalf("after the rollback: %v", err)
	}
}

func TestReorgIgnoresAMismatchThatGoesAway(t *testing.T) {
	chain := &fakeChain{oldest: 1}
	g := newGuard(chain)
	g.indexTo(t, chain, 100, 110)
	chain.fork, chain.forkAt = "bad-node", 105
	if err := g.tick(time.Minute, 0); !errors.Is(err, ErrChainMismatch) {
		t.Fatalf("mismatch: %v", err)
	}
	chain.fork = ""
	if err := g.tick(time.Minute, 0); err != nil {
		t.Fatalf("recovered: %v", err)
	}
	// Seen again later, it starts over instead of counting as confirmed.
	chain.fork = "bad-node"
	if err := g.tick(time.Minute, 0); !errors.Is(err, ErrChainMismatch) || len(g.db.rollbacks) != 0 {
		t.Fatalf("err=%v rollbacks=%d", err, len(g.db.rollbacks))
	}
}

func TestReorgNeverRollsBackOnPartialEvidence(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(first, second *fakeChain)
		want   string
	}{
		"an endpoint still has the old chain": {func(first, _ *fakeChain) {
			first.fork, first.forkAt = "fork", 105
		}, "still has the indexed chain"},
		"endpoints have two different new chains": {func(first, second *fakeChain) {
			first.fork, first.forkAt, second.fork, second.forkAt = "x", 105, "y", 105
		}, "disagree about ledger"},
		"nothing in common": {func(first, second *fakeChain) {
			first.fork, second.fork = "new", "new"
		}, "no common ledger"},
		"the network restarted from ledger 1": {func(first, second *fakeChain) {
			first.fork, first.latest, second.fork, second.latest = "new", 5, "new", 5
		}, "start again with an empty database"},
	} {
		t.Run(name, func(t *testing.T) {
			first, second := &fakeChain{oldest: 1}, &fakeChain{oldest: 1, latest: 400}
			g := newGuard(first, second)
			g.indexTo(t, first, 300, 310)
			second.latest = 310
			tc.change(first, second)
			passes := g.passes
			var err error
			for range 4 {
				err = g.tick(time.Minute, 0)
			}
			if !errors.Is(err, ErrChainMismatch) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if len(g.db.rollbacks) != 0 || g.passes != passes {
				t.Fatalf("rollbacks=%d, passes run=%d", len(g.db.rollbacks), g.passes-passes)
			}
		})
	}
}

func TestReorgRespectsMaxDepth(t *testing.T) {
	chain := &fakeChain{oldest: 1}
	g := newGuard(chain)
	g.indexTo(t, chain, 100, 190, 201)
	chain.fork, chain.forkAt = "fork", 150
	_ = g.tick(time.Minute, 0)
	if err := g.tick(time.Minute, 0); !errors.Is(err, ErrChainMismatch) || len(g.db.rollbacks) != 0 {
		t.Fatalf("101 ledgers deep: err=%v rollbacks=%d", err, len(g.db.rollbacks))
	}
	g.MaxDepth = 101
	if err := g.tick(time.Minute, 0); err != nil || len(g.db.rollbacks) != 1 {
		t.Fatalf("with a larger limit: err=%v rollbacks=%d", err, len(g.db.rollbacks))
	}
}

func TestReorgCheckToleratesOrdinaryRPCTrouble(t *testing.T) {
	chain := &fakeChain{oldest: 1}
	g := newGuard(chain)
	g.indexTo(t, chain, 100, 110)

	// One ledger behind, as after failing over: compared at an older checkpoint.
	chain.latest = 109
	if err := g.tick(time.Minute, 1); err != nil {
		t.Fatalf("lagging endpoint: %v", err)
	}
	// Unreachable: ingestion reports its own error, so the guard stays out of
	// the way, but the events stored meanwhile still get a checkpoint later.
	chain.err = errors.New("connection refused")
	if err := g.tick(time.Minute, 1); err != nil {
		t.Fatalf("unreachable endpoint: %v", err)
	}
	chain.err, chain.latest = nil, 115
	if err := g.tick(time.Second, 0); err != nil || g.db.checkpoints[0].Ledger != 115 {
		t.Fatalf("recovered: err=%v newest=%+v", err, g.db.checkpoints[0])
	}
	// Down for longer than RPC keeps ledgers: nothing left to compare.
	chain.oldest, chain.latest, chain.fork, chain.forkAt = 5000, 6000, "any", 1
	if err := g.tick(time.Minute, 0); err != nil || g.db.checkpoints[0].Ledger != 6000 {
		t.Fatalf("aged out: err=%v newest=%+v", err, g.db.checkpoints[0])
	}
}

func TestReorgCheckIsIdleBetweenIntervals(t *testing.T) {
	chain := &fakeChain{oldest: 1}
	g := newGuard(chain)
	g.indexTo(t, chain, 100)
	chain.reads = 0
	for range 5 {
		if err := g.tick(10*time.Second, 0); err != nil {
			t.Fatal(err)
		}
	}
	if chain.reads != 0 {
		t.Errorf("read %d ledgers with nothing stored and no check due", chain.reads)
	}
}

func TestReorgKeepsThePassError(t *testing.T) {
	chain := &fakeChain{oldest: 1, latest: 10}
	g := newGuard(chain)
	boom := errors.New("getEvents failed")
	err := g.Do(context.Background(), func(context.Context) (int, error) { return 1, boom })
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	if len(g.db.checkpoints) != 1 {
		t.Error("events a failed pass stored have no checkpoint")
	}
}

// Both loops report what they stored, which is what makes the guard record it.
func TestIngestersReportStoredEventsToTheGuard(t *testing.T) {
	page := supplyPostedPage(t)
	for name, run := range map[string]func(*Ingester) error{
		"main":      func(in *Ingester) error { return in.Run(context.Background()) },
		"reporters": func(in *Ingester) error { return in.RunReporters(context.Background()) },
	} {
		t.Run(name, func(t *testing.T) {
			chain := &fakeChain{oldest: 1, latest: 10}
			g := newGuard(chain)
			in := newIngester(&fakeRPC{latest: 10, pages: map[string]protocol.GetEventsResponse{
				"": {Events: page, Cursor: "0000000042949672960-0000000001"},
			}}, &fakeStore{})
			in.RegistryID = in.ContractIDs[0]
			in.Guard = g.ReorgGuard
			if err := run(in); err != nil {
				t.Fatal(err)
			}
			if in.stored.Load() != 1 || len(g.db.checkpoints) != 1 {
				t.Errorf("stored=%d checkpoints=%d", in.stored.Load(), len(g.db.checkpoints))
			}
		})
	}
}
