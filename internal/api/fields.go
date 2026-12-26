package api

import (
	"net/http"
	"strings"
)

// filterFields allows clients to specify which fields to return via the 'fields' query parameter.
func filterFields(data map[string]any, r *http.Request) map[string]any {
	param := r.URL.Query().Get("fields")
	if param == "" {
		return data
	}
	allowed := make(map[string]bool)
	for _, f := range strings.Split(param, ",") {
		allowed[strings.TrimSpace(f)] = true
	}
	filtered := make(map[string]any)
	for k, v := range data {
		if allowed[k] {
			filtered[k] = v
		}
	}
	return filtered
}
