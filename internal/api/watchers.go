package api

import (
	"net/http"
	"time"
)

// Watcher is one address subscribed to an asset's coverage updates.
type Watcher struct {
	Address      string    `json:"address"`
	SubscribedAt time.Time `json:"subscribed_at"`
	Ledger       int64     `json:"ledger"`
}

// assetWatchers lists the watchers subscribed to an asset.
func (s *Server) assetWatchers(w http.ResponseWriter, r *http.Request) {
	sac, ok := parseSAC(w, r)
	if !ok {
		return
	}
	limit, ok := parseLimit(w, r)
	if !ok {
		return
	}
	if !s.requireAsset(w, r, sac) {
		return
	}
	const offset = 0
	watchers, err := s.Store.GetAssetWatchers(r.Context(), sac, limit, offset)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	resp := map[string]any{"watchers": watchers}
	if len(watchers) == limit {
		resp["next_offset"] = offset + len(watchers)
	}
	writeJSON(w, http.StatusOK, resp)
}
