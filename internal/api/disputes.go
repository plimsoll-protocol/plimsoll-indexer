package api

import (
	"net/http"

	"github.com/stellar/go-stellar-sdk/strkey"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/coverage"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// listedDispute names the disputed asset, which a list for one asset leaves to
// its URL.
type listedDispute struct {
	SAC string `json:"sac"`
	coverage.Dispute
}

// disputes lists disputes across every asset, newest-opened first (#361). A
// filter that matches nothing gives an empty list, not a 404.
func (s *Server) disputes(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	f := store.DisputeFilter{SAC: q.Get("sac"), Reporter: q.Get("reporter"), Disputer: q.Get("disputer")}
	if f.SAC != "" && !strkey.IsValidContractAddress(f.SAC) {
		writeErrorDetails(w, http.StatusBadRequest, codeInvalidSAC, "sac must be a contract strkey",
			map[string]any{"parameter": "sac", "value": f.SAC})
		return
	}
	for _, p := range []struct{ name, value string }{{"reporter", f.Reporter}, {"disputer", f.Disputer}} {
		if p.value != "" && !strkey.IsValidEd25519PublicKey(p.value) && !strkey.IsValidContractAddress(p.value) {
			writeErrorDetails(w, http.StatusBadRequest, codeInvalidReporterAddress,
				p.name+" must be an account or contract strkey",
				map[string]any{"parameter": p.name, "value": p.value})
			return
		}
	}
	var ok bool
	if f.Status, ok = parseDisputeStatus(w, r); !ok {
		return
	}
	page, ok := parsePageRequest(w, r)
	if !ok {
		return
	}
	list, err := s.Store.ListDisputes(r.Context(), f, page.Limit+1, page.Offset)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	body := map[string]any{}
	var next *int
	if len(list) > page.Limit {
		list = list[:page.Limit]
		n := page.Offset + page.Limit
		next = &n
	}
	out := make([]listedDispute, 0, len(list))
	for _, d := range list {
		out = append(out, listedDispute{SAC: d.SAC, Dispute: d})
	}
	body["disputes"] = out
	setNextPage(body, page, next)
	writeJSON(w, http.StatusOK, body)
}
