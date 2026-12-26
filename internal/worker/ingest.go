// Package worker runs the indexer's periodic jobs.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	protocol "github.com/stellar/go-stellar-sdk/protocols/rpc"
	"go.opentelemetry.io/otel"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/metrics"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/webhook"
)

const (
	// reporterCursorName is the cursor of the registry watcher. It is separate
	// from cursorName so the tight reporter loop and the main ingest loop do
	// not move each other's position.
	reporterCursorName = "reporters"
	// CursorName is the ingest cursor the indexer resumes from.
	CursorName = "plimsoll-events"
	cursorName = CursorName
	pageLimit  = 200
)

// EventSource is the RPC surface ingestion needs.
type EventSource interface {
	GetEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error)
	GetLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error)
}

type eventSource = EventSource

// eventStore is the storage surface ingestion needs.
type eventStore interface {
	Progress(ctx context.Context, name string) (store.Progress, error)
	ApplyEvents(ctx context.Context, name, cursor string, ledger uint32, raw []soroban.RawEvent, events []any) error
	TryIngestStreamLock(ctx context.Context, name string) (func(), bool, error)
	LatestReporterReports(ctx context.Context) ([]store.ReporterLatestReport, error)
}

type writeCapacityStore interface {
	WaitForWriteCapacity(ctx context.Context) error
}

type ingestMetrics interface {
	SetIngestProgress(ingested, latest uint32)
}

// Ingester copies Plimsoll contract events from RPC into Postgres.
type Ingester struct {
	RPC EventSource
	// RPCs, when set, is every endpoint in failover order and takes precedence
	// over RPC. RPCURLs names them in logs.
	RPCs        []EventSource
	RPCURLs     []string
	Store       eventStore
	ContractIDs []string
	// RegistryID is the reporter registry contract. RunReporters watches it
	// alone, on its own cursor, so registrations are indexed promptly.
	RegistryID             string
	StartLedger            uint32
	Workers                int
	ReporterStaleThreshold time.Duration
	Log                    *slog.Logger
	// OnProgress, when set, is called after each page with the ledger the
	// scan has reached. Reindex uses it to report progress every 1 000
	// ledgers; normal ingestion leaves it nil.
	OnProgress           func(scannedLedger uint32)
	Metrics              ingestMetrics
	SupplyDropNotifier   supplyDropNotifier
	SupplyDropDispatcher *webhook.Dispatcher
	// Events selects the event types decoded into typed rows. Every event is
	// still kept in raw_events, so a wider filter can be applied later with
	// replay.
	Events soroban.EventFilter
	// BatchSize is the maximum number of events requested per getEvents page.
	// Zero uses the default of 200. Raising it trades larger transactions for
	// fewer RPC round trips.
	BatchSize int
	// FailoverCooldown is how long an endpoint that failed is skipped before
	// failover tries it again. Zero retries failed endpoints on every call.
	FailoverCooldown time.Duration
	// Guard, when set, checks that RPC still serves the chain the index was
	// built from and rolls back if it does not. Ingesters writing to the same
	// store must share one.
	Guard *ReorgGuard

	// stored counts the events written by the current pass.
	stored atomic.Int64

	// mu guards the fields below: contract streams are ingested concurrently.
	mu sync.Mutex
	// currentRPC indexes the endpoint in RPCs that answered last. cooldownUntil
	// holds the time each endpoint becomes eligible again after a failure.
	currentRPC    int
	cooldownUntil []time.Time
	reportTimes   []time.Time
}

// pageLimit returns the configured event page size, falling back to the
// default when BatchSize is unset.
func (in *Ingester) pageLimit() int {
	if in.BatchSize > 0 {
		return in.BatchSize
	}
	return pageLimit
}

// batchSizeOrDefault returns n when positive, otherwise the default event page
// size.
func batchSizeOrDefault(n int) int {
	if n > 0 {
		return n
	}
	return pageLimit
}

// Run pulls every available page once. Call it on a ticker.
func (in *Ingester) Run(ctx context.Context) (spanErr error) {
	ctx, span := otel.Tracer("plimsoll-indexer/worker").Start(ctx, "ingest.run")
	defer func() { finishWorkerSpan(span, spanErr) }()

	return in.guarded(ctx, in.run)
}

// guarded runs one pass under Guard, or on its own without one.
func (in *Ingester) guarded(ctx context.Context, pass func(context.Context) error) error {
	if in.Guard == nil {
		return pass(ctx)
	}
	return in.Guard.Do(ctx, func(ctx context.Context) (int, error) {
		in.stored.Store(0)
		err := pass(ctx)
		return int(in.stored.Load()), err
	})
}

func (in *Ingester) run(ctx context.Context) error {
	contractIDs := uniqueStrings(in.ContractIDs)
	if len(contractIDs) == 0 {
		return nil
	}
	if len(contractIDs) == 1 {
		if err := in.runStream(ctx, store.LegacyIngestCursorName, contractIDs, store.Progress{}); err != nil {
			return err
		}
		return in.checkStaleReporters(ctx)
	}

	legacyProgress, err := in.Store.Progress(ctx, store.LegacyIngestCursorName)
	if err != nil {
		return fmt.Errorf("read legacy progress: %w", err)
	}
	streams := make([]ingestStream, len(contractIDs))
	for i, contractID := range contractIDs {
		streams[i] = ingestStream{
			name:        store.ContractIngestCursorName(contractID),
			contractIDs: []string{contractID},
		}
	}
	workers := in.Workers
	if workers <= 0 {
		workers = 2
	}
	if workers > len(streams) {
		workers = len(streams)
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	jobs := make(chan ingestStream, len(streams))
	for _, stream := range streams {
		jobs <- stream
	}
	close(jobs)

	var wg sync.WaitGroup
	var once sync.Once
	var runErr error
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for stream := range jobs {
				if err := in.runStream(ctx, stream.name, stream.contractIDs, legacyProgress); err != nil {
					once.Do(func() {
						runErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if runErr != nil {
		return runErr
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("ingest streams: %w", err)
	}
	return in.checkStaleReporters(ctx)
}

type ingestStream struct {
	name        string
	contractIDs []string
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	unique := make([]string, 0, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		unique = append(unique, value)
	}
	return unique
}

func (in *Ingester) runStream(ctx context.Context, cursorName string, contractIDs []string, fallback store.Progress) error {
	unlock, acquired, err := in.Store.TryIngestStreamLock(ctx, cursorName)
	if err != nil {
		return fmt.Errorf("lock ingest stream %s: %w", cursorName, err)
	}
	if !acquired {
		in.Log.Info("ingest stream is owned by another worker; skipping", "stream", cursorName)
		return nil
	}
	defer unlock()

	progress, err := in.Store.Progress(ctx, cursorName)
	if err != nil {
		return fmt.Errorf("read progress for %s: %w", cursorName, err)
	}
	latestLedger := progress.ScannedLedger
	if in.Metrics != nil {
		latest, err := in.getLatestLedger(ctx)
		if err != nil {
			in.Log.Warn("could not refresh ingest metrics", "err", err)
		} else {
			latestLedger = latest.Sequence
			in.Metrics.SetIngestProgress(progress.ScannedLedger, latestLedger)
		}
	}
	cursor := progress.Cursor
	if cursor == "" && progress.ScannedLedger == 0 {
		cursor = fallback.Cursor
		if cursor != "" {
			progress = fallback
		}
	}
	if cursor != "" {
		if _, err := protocol.ParseCursor(cursor); err != nil {
			in.Log.Warn("ingest cursor is unreadable; resuming from last committed ledger",
				"stream", cursorName, "cursor", cursor, "last_committed_ledger", progress.ScannedLedger, "error", err)
			cursor = ""
		}
	}
	recovered := false
	limit := in.pageLimit()
	for {
		req := protocol.GetEventsRequest{
			Filters: []protocol.EventFilter{{
				EventType:   protocol.EventTypeSet{protocol.EventTypeContract: nil},
				ContractIDs: contractIDs,
			}},
			Pagination: &protocol.PaginationOptions{Limit: uint(limit)},
		}
		if cursor != "" {
			c, err := protocol.ParseCursor(cursor)
			if err != nil {
				in.Log.Warn("ingest cursor is unreadable; resuming from last committed ledger",
					"stream", cursorName, "cursor", cursor, "last_committed_ledger", progress.ScannedLedger, "error", err)
				cursor = ""
			}
			if cursor != "" {
				req.Pagination.Cursor = &c
			}
		}
		if cursor == "" {
			start, err := in.startLedgerFrom(ctx, contractIDs, progress.ScannedLedger)
			if err != nil {
				return err
			}
			req.StartLedger = start
		}

		if err := in.waitForWriteCapacity(ctx); err != nil {
			return err
		}
		resp, err := in.getEvents(ctx, req)
		if err != nil {
			// A cursor older than RPC's retention window is refused, and
			// retrying the same cursor can only be refused again, so ingestion
			// would stay wedged until someone cleared the cursor by hand.
			// Restart from the oldest ledger RPC still serves. Events in the
			// gap are gone from RPC for good; the warning is the record that
			// they were skipped. Recover once per run so a persistent refusal
			// cannot spin.
			if cursor != "" && !recovered && outsideRetention(err) {
				in.Log.Warn("ingest cursor is older than RPC retention; restarting from the oldest ledger RPC serves and skipping the gap",
					"cursor", cursor, "stream", cursorName, "scanned_to_ledger", progress.ScannedLedger,
					"last_event_ledger", progress.EventLedger, "error", err)
				cursor, recovered = "", true
				continue
			}
			return fmt.Errorf("getEvents: %w", err)
		}
		raw, decoded, err := decodePage(resp.Events, in.Events)
		if err != nil {
			return err
		}
		supplyDrops, err := in.findSupplyDrops(ctx, decoded)
		if err != nil {
			return err
		}
		if err := in.Store.ApplyEvents(ctx, cursorName, resp.Cursor, resp.LatestLedger, raw, decoded); err != nil {
			return fmt.Errorf("apply events: %w", err)
		}
		in.stored.Add(int64(len(raw)))
		in.notifySupplyDrops(ctx, supplyDrops)
		if resp.LatestLedger > 0 {
			if resp.LatestLedger >= progress.ScannedLedger && progress.ScannedLedger > 0 {
				metrics.IngestLagLedgers.Set(float64(resp.LatestLedger - progress.ScannedLedger))
			} else {
				metrics.IngestLagLedgers.Set(0)
			}
		}
		in.countEvents(decoded)
		if in.OnProgress != nil {
			if c, err := protocol.ParseCursor(resp.Cursor); err == nil {
				in.OnProgress(c.Ledger)
			}
		}
		if resp.LatestLedger > latestLedger {
			latestLedger = resp.LatestLedger
		}
		if in.Metrics != nil {
			in.Metrics.SetIngestProgress(resp.LatestLedger, latestLedger)
		}
		if len(decoded) > 0 {
			in.Log.Info("ingested events", "stream", cursorName, "count", len(decoded), "latest_ledger", resp.LatestLedger)
		}
		cursor = resp.Cursor
		if c, err := protocol.ParseCursor(resp.Cursor); err == nil {
			progress.ScannedLedger = c.Ledger
		}
		if len(resp.Events) < limit {
			return nil
		}
	}
}

// countEvents updates the process-wide ingest counters for one applied page.
func (in *Ingester) countEvents(events []any) {
	for _, ev := range events {
		switch ev.(type) {
		case soroban.AssetListed:
			metrics.EventsIngestedTotal.WithLabelValues("asset_listed").Inc()
		case soroban.SupplyPosted:
			metrics.EventsIngestedTotal.WithLabelValues("supply_posted").Inc()
		case soroban.ReservePosted:
			metrics.EventsIngestedTotal.WithLabelValues("reserve_posted").Inc()
			metrics.ReportsIngestedTotal.Inc()
			in.recordReportTime(time.Now())
		case soroban.ReporterSet:
			metrics.EventsIngestedTotal.WithLabelValues("reporter_set").Inc()
		case soroban.ReporterRevoked:
			metrics.EventsIngestedTotal.WithLabelValues("reporter_revoked").Inc()
		case soroban.StakeChanged:
			metrics.EventsIngestedTotal.WithLabelValues("stake_changed").Inc()
		case soroban.BondLocked:
			metrics.EventsIngestedTotal.WithLabelValues("bond_locked").Inc()
		case soroban.BondReleased:
			metrics.EventsIngestedTotal.WithLabelValues("bond_released").Inc()
		}
	}
}

func (in *Ingester) waitForWriteCapacity(ctx context.Context) error {
	gate, ok := in.Store.(writeCapacityStore)
	if !ok {
		return nil
	}
	start := time.Now()
	if err := gate.WaitForWriteCapacity(ctx); err != nil {
		return fmt.Errorf("wait for database write capacity: %w", err)
	}
	if waited := time.Since(start); waited >= 100*time.Millisecond && in.Log != nil {
		in.Log.Info("paused ingestion while database write pool was full", "waited", waited)
	}
	return nil
}

// RunReporters indexes reporter_set and reporter_revoked events from the
// registry contract on their own cursor.
//
// The main ingest loop already stores these events, but only on
// INGEST_INTERVAL (10s by default), which is two ledgers. A registration is
// metadata, not history, so waiting for the periodic reconcile (15m) or even
// another two ledgers is avoidable: this loop runs on REPORTER_INTERVAL (5s by
// default, about one ledger), which puts a new reporter at /v1/reporters
// within one ledger of registration. Writing the same event twice is
// harmless: rows are keyed by event id and reporter changes are ordered by
// ledger.
func (in *Ingester) RunReporters(ctx context.Context) (spanErr error) {
	ctx, span := otel.Tracer("plimsoll-indexer/worker").Start(ctx, "ingest.reporters")
	defer func() { finishWorkerSpan(span, spanErr) }()

	if in.RegistryID == "" {
		return errors.New("reporter registry id is not configured")
	}
	return in.guarded(ctx, in.runReporters)
}

func (in *Ingester) runReporters(ctx context.Context) error {
	unlock, acquired, err := in.Store.TryIngestStreamLock(ctx, reporterCursorName)
	if err != nil {
		return fmt.Errorf("lock reporter stream: %w", err)
	}
	if !acquired {
		in.Log.Info("reporter stream is owned by another worker; skipping")
		return nil
	}
	defer unlock()

	progress, err := in.Store.Progress(ctx, reporterCursorName)
	if err != nil {
		return fmt.Errorf("read reporter progress: %w", err)
	}
	cursor := progress.Cursor
	recovered := false
	limit := in.pageLimit()
	for {
		req := protocol.GetEventsRequest{
			Filters: []protocol.EventFilter{{
				EventType:   protocol.EventTypeSet{protocol.EventTypeContract: nil},
				ContractIDs: []string{in.RegistryID},
			}},
			Pagination: &protocol.PaginationOptions{Limit: uint(limit)},
		}
		if cursor != "" {
			c, err := protocol.ParseCursor(cursor)
			if err != nil {
				in.Log.Warn("reporter cursor is unreadable; resuming from last committed ledger",
					"cursor", cursor, "last_committed_ledger", progress.ScannedLedger, "error", err)
				cursor = ""
			}
			if cursor != "" {
				req.Pagination.Cursor = &c
			}
		}
		if cursor == "" {
			start, err := in.startLedgerFrom(ctx, []string{in.RegistryID}, progress.ScannedLedger)
			if err != nil {
				return err
			}
			req.StartLedger = start
		}

		if err := in.waitForWriteCapacity(ctx); err != nil {
			return err
		}
		resp, err := in.getEvents(ctx, req)
		if err != nil {
			if cursor != "" && !recovered && outsideRetention(err) {
				in.Log.Warn("reporter cursor is older than RPC retention; restarting from the oldest ledger RPC serves",
					"cursor", cursor, "error", err)
				cursor, recovered = "", true
				continue
			}
			return fmt.Errorf("getEvents for reporters: %w", err)
		}
		raw, decoded, err := decodePage(resp.Events, in.Events)
		if err != nil {
			return err
		}
		events := reporterEvents(decoded)
		if err := in.Store.ApplyEvents(ctx, reporterCursorName, resp.Cursor, resp.LatestLedger, raw, events); err != nil {
			return fmt.Errorf("apply reporter events: %w", err)
		}
		in.stored.Add(int64(len(raw)))
		if len(events) > 0 {
			in.Log.Info("indexed reporter events", "count", len(events), "latest_ledger", resp.LatestLedger)
		}
		cursor = resp.Cursor
		if c, err := protocol.ParseCursor(resp.Cursor); err == nil {
			progress.ScannedLedger = c.Ledger
		}
		if len(resp.Events) < limit {
			return nil
		}
	}
}

// reporterEvents keeps only the registry events the reporters table is built
// from, so another event type on the same contract cannot move this cursor's
// work along.
func reporterEvents(events []any) []any {
	out := make([]any, 0, len(events))
	for _, ev := range events {
		switch ev.(type) {
		case soroban.ReporterSet, soroban.ReporterRevoked:
			out = append(out, ev)
		}
	}
	return out
}

func (in *Ingester) recordReportTime(now time.Time) {
	in.mu.Lock()
	defer in.mu.Unlock()
	cutoff := now.Add(-time.Minute)
	valid := 0
	for _, t := range in.reportTimes {
		if t.After(cutoff) {
			in.reportTimes[valid] = t
			valid++
		}
	}
	in.reportTimes = append(in.reportTimes[:valid], now)
	metrics.ReportsPerMinute.Set(float64(len(in.reportTimes)))
}

func (in *Ingester) checkStaleReporters(ctx context.Context) error {
	if in.ReporterStaleThreshold == 0 {
		return nil
	}
	reports, err := in.Store.LatestReporterReports(ctx)
	if err != nil {
		return fmt.Errorf("check stale reporters: %w", err)
	}
	now := time.Now()
	for _, report := range reports {
		age := now.Sub(report.AsOf)
		if age > in.ReporterStaleThreshold {
			in.Log.Warn("reporter report is stale",
				"reporter", report.Reporter,
				"age", age.Round(time.Second).String(),
				"report_as_of", report.AsOf.UTC(),
				"threshold", in.ReporterStaleThreshold.String())
		}
	}
	return nil
}

// outsideRetention reports whether RPC refused the request because the ledger
// it asked for has aged out. RPC answers -32600 ("invalid request") for this
// alongside genuinely malformed requests, so the message is the only thing
// that distinguishes it.
func outsideRetention(err error) bool {
	return strings.Contains(err.Error(), "must be within the ledger range")
}

// decodePage turns one page of RPC events into the typed events this indexer
// stores. raw keeps every event in the page, including the ones filter leaves
// out or the decoder does not track, so they can be decoded later (see store.ReplayRawEvents).
//
// Every event a page carries is kept. RPC used to mark events raised by calls
// that later failed with inSuccessfulContractCall=false, and stopped sending
// the field once it only ever returned events from successful calls. Filtering
// on it silently dropped every event once the field went missing, which wedged
// ingestion, so the filter is gone rather than defaulted either way.
func decodePage(events []protocol.EventInfo, filter soroban.EventFilter) ([]soroban.RawEvent, []any, error) {
	raw := make([]soroban.RawEvent, 0, len(events))
	decoded := make([]any, 0, len(events))
	for _, e := range events {
		raw = append(raw, soroban.NewRawEvent(e))
		ev, err := filter.Decode(e)
		if err != nil {
			// Keep the event raw and carry it to the dead letter queue, so one
			// malformed event cannot wedge the ingest cursor (#306).
			decoded = append(decoded, soroban.NewFailedEvent(e, err))
			continue
		}
		if ev != nil {
			decoded = append(decoded, ev)
		}
	}
	return raw, decoded, nil
}

// startLedgerFrom resolves the first ledger to request. committed, when set,
// is the last ledger the store committed before a crash; resuming from it
// instead of START_LEDGER skips history that is already indexed. ApplyEvents
// is idempotent, so replaying the events of that ledger is safe.
func (in *Ingester) startLedgerFrom(ctx context.Context, contractIDs []string, committed uint32) (uint32, error) {
	latest, err := in.getLatestLedger(ctx)
	if err != nil {
		return 0, fmt.Errorf("getLatestLedger: %w", err)
	}
	start := committed
	if start == 0 {
		start = in.StartLedger
	}
	if start == 0 || start > latest.Sequence {
		start = latest.Sequence
	}
	// RPC keeps roughly 7 days; asking for older ledgers is an error.
	probe, err := in.getEvents(ctx, protocol.GetEventsRequest{
		StartLedger: latest.Sequence,
		Filters:     []protocol.EventFilter{{ContractIDs: contractIDs}},
		Pagination:  &protocol.PaginationOptions{Limit: 1},
	})
	if err == nil && start < probe.OldestLedger {
		in.Log.Warn("start ledger is outside RPC retention; earlier events are lost",
			"start_ledger", start, "oldest_ledger", probe.OldestLedger)
		start = probe.OldestLedger
	}
	return start, nil
}

func (in *Ingester) sources() []EventSource {
	if len(in.RPCs) > 0 {
		return in.RPCs
	}
	if in.RPC != nil {
		return []EventSource{in.RPC}
	}
	return nil
}

func (in *Ingester) endpointName(i int) string {
	if i >= 0 && i < len(in.RPCURLs) && in.RPCURLs[i] != "" {
		return in.RPCURLs[i]
	}
	return fmt.Sprintf("endpoint-%d", i)
}

// failover runs call against the endpoint that answered last, then the others
// in order, and remembers the one that worked. An error every endpoint would
// give the same answer to (a ledger outside retention) is returned at once.
func failover[T any](ctx context.Context, in *Ingester, call func(EventSource) (T, error)) (T, error) {
	var zero T
	srcs := in.sources()
	switch len(srcs) {
	case 0:
		return zero, errors.New("no RPC source configured")
	case 1:
		return call(srcs[0])
	}

	in.mu.Lock()
	start := in.currentRPC
	now := time.Now()
	in.mu.Unlock()
	n := len(srcs)
	// Skip endpoints that failed within FailoverCooldown, unless every endpoint
	// is cooling down; then try them all so an outage cannot pin ingestion to
	// an empty candidate list.
	order := make([]int, 0, n)
	for i := range n {
		idx := (start + i) % n
		if !in.isCoolingDown(idx, now) {
			order = append(order, idx)
		}
	}
	if len(order) == 0 {
		for i := range n {
			order = append(order, (start+i)%n)
		}
	}
	var lastErr error
	for pos, idx := range order {
		resp, err := call(srcs[idx])
		if err == nil {
			in.setCurrentRPC(idx)
			in.clearCoolingDown(idx)
			return resp, nil
		}
		if ctx.Err() != nil {
			return zero, ctx.Err()
		}
		if outsideRetention(err) {
			return zero, err
		}
		lastErr = err
		in.setCoolingDown(idx, in.FailoverCooldown)
		next := order[(pos+1)%len(order)]
		in.Log.Warn("rpc endpoint connection failure, failing over to next endpoint",
			"failed_endpoint", in.endpointName(idx),
			"next_endpoint", in.endpointName(next),
			"error", err,
		)
	}
	in.setCurrentRPC(0)
	return zero, fmt.Errorf("all %d RPC endpoints failed: %w", n, lastErr)
}

func (in *Ingester) isCoolingDown(idx int, now time.Time) bool {
	in.mu.Lock()
	defer in.mu.Unlock()
	return idx < len(in.cooldownUntil) && now.Before(in.cooldownUntil[idx])
}

func (in *Ingester) setCoolingDown(idx int, d time.Duration) {
	if d <= 0 {
		return
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	if len(in.cooldownUntil) < len(in.sources()) {
		cooldown := make([]time.Time, len(in.sources()))
		copy(cooldown, in.cooldownUntil)
		in.cooldownUntil = cooldown
	}
	if idx < len(in.cooldownUntil) {
		in.cooldownUntil[idx] = time.Now().Add(d)
	}
}

func (in *Ingester) clearCoolingDown(idx int) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if idx < len(in.cooldownUntil) {
		in.cooldownUntil[idx] = time.Time{}
	}
}

func (in *Ingester) setCurrentRPC(idx int) {
	in.mu.Lock()
	in.currentRPC = idx
	in.mu.Unlock()
}

func (in *Ingester) getEvents(ctx context.Context, req protocol.GetEventsRequest) (protocol.GetEventsResponse, error) {
	return failover(ctx, in, func(src EventSource) (protocol.GetEventsResponse, error) {
		return src.GetEvents(ctx, req)
	})
}

func (in *Ingester) getLatestLedger(ctx context.Context) (protocol.GetLatestLedgerResponse, error) {
	return failover(ctx, in, func(src EventSource) (protocol.GetLatestLedgerResponse, error) {
		return src.GetLatestLedger(ctx)
	})
}
