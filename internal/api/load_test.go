package api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/loadtest"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/soroban"
)

// loadConcurrency is the number of requests the API must answer at once (#365).
const loadConcurrency = 1000

// TestThousandConcurrentRequests runs the real handler on a real Postgres with
// 1000 requests inside it at the same moment: a gate in front of the handler
// holds each one until all have arrived. Every answer must be the one the same
// request gets on an idle server. Latency is logged, not asserted, because it
// depends on the machine; a request that takes longer than the client timeout
// fails.
func TestThousandConcurrentRequests(t *testing.T) {
	db := openIntegrationStore(t)
	paths := seedForLoad(t, db.ApplyEvents)

	handler := (&Server{
		Store: db,
		CORS:  []string{"*"},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:   func() time.Time { return now },
	}).Handler()

	idle := httptest.NewServer(handler)
	defer idle.Close()
	want := map[string][]byte{}
	for _, p := range paths {
		resp, err := http.Get(idle.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("%s on an idle server: status %d, %v", p, resp.StatusCode, err)
		}
		want[p] = body
	}

	var arrived atomic.Int64
	gate := make(chan struct{})
	busy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if arrived.Add(1) == loadConcurrency {
			close(gate)
		}
		select {
		case <-gate:
			handler.ServeHTTP(w, r)
		case <-r.Context().Done():
		}
	}))
	defer busy.Close()

	// The first 1000 go through the gate together; the rest keep the server
	// loaded while those drain.
	res, err := loadtest.Run(context.Background(), loadtest.Config{
		BaseURL:     busy.URL,
		Paths:       paths,
		Concurrency: loadConcurrency,
		Requests:    3 * loadConcurrency,
		Timeout:     90 * time.Second,
		Check: func(path string, status int, body []byte) error {
			if status != http.StatusOK {
				return fmt.Errorf("%s: status %d", path, status)
			}
			if !bytes.Equal(body, want[path]) {
				return fmt.Errorf("%s: the answer under load differs from the idle one", path)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%d requests in flight at once\n%s", loadConcurrency, res)
	if res.Failed != 0 || res.Requests != 3*loadConcurrency {
		t.Errorf("%d of %d requests failed", res.Failed, res.Requests)
	}
}

// seedForLoad stores assets with supply and reports, and returns the read
// endpoints to request.
func seedForLoad(t *testing.T, apply func(context.Context, string, string, uint32, []soroban.RawEvent, []any) error) []string {
	t.Helper()
	const assets = 25
	var events []any
	meta := func(ledger int) soroban.Meta {
		return soroban.Meta{ID: fmt.Sprintf("load-%06d", len(events)), Ledger: uint32(ledger), ClosedAt: now.Add(-time.Hour), TxHash: "tx"}
	}
	const reporter = "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
	events = append(events, soroban.ReporterSet{Meta: meta(1), Reporter: reporter, Role: 3, Name: "Acme"})
	paths := []string{"/healthz", "/v1/assets", "/v1/reporters"}
	for i := range assets {
		id := strkey.MustEncode(strkey.VersionByteContract, bytes.Repeat([]byte{byte(i + 1)}, 32))
		events = append(events, soroban.AssetListed{Meta: meta(10), SAC: id, Code: fmt.Sprintf("A%02d", i), Issuer: reporter})
		for n := range 10 {
			events = append(events,
				soroban.SupplyPosted{Meta: meta(20 + n), SAC: id, Amount: big.NewInt(1_000_0000000), AtLedger: uint32(20 + n),
					BreakdownHash: strings.Repeat("ab", 32), Poster: reporter},
				soroban.ReservePosted{Meta: meta(20 + n), SAC: id, Tier: 2, Amount: big.NewInt(1_100_0000000),
					AsOf: now.Add(-time.Duration(20-n) * time.Hour), Reporter: reporter, DocHash: strings.Repeat("cd", 32),
					DocURI: "https://example.com/report.pdf"})
		}
		paths = append(paths, "/v1/assets/"+id, "/v1/assets/"+id+"/coverage")
	}
	if err := apply(context.Background(), "plimsoll-events", "cur", 100, nil, events); err != nil {
		t.Fatal(err)
	}
	return paths
}
