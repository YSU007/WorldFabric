package studio

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestProductionSpatialTilesRequireDiagnosticsScope(t *testing.T) {
	for _, path := range []string{Prefix + "/spatial/tiles", Prefix + "/spatial/tiles/watch", Prefix + "/spatial/chunks/0/0", Prefix + "/spatial/chunks"} {
		operation, permission := studioProductionRoute(path)
		for _, tc := range []struct {
			method string
			role   string
			want   bool
		}{
			{http.MethodGet, "Viewer", false},
			{http.MethodGet, "Developer", true},
			{http.MethodPost, "Administrator", false},
		} {
			r := httptest.NewRequest(tc.method, path, nil)
			if got := permitsProductionRequest(r, tc.role, operation, permission); got != tc.want {
				t.Errorf("%s %s %s permission: got %t want %t", tc.method, path, tc.role, got, tc.want)
			}
		}
	}
}

func TestProductionDebugObserverHistoryRequiresDiagnosticsScope(t *testing.T) {
	path := Prefix + "/events"
	operation, permission := studioProductionRoute(path)
	for _, c := range []struct {
		role, query string
		allowed     bool
	}{
		{"Viewer", "", true},
		{"Viewer", "?debugObserver=1", false},
		{"Viewer", "?debugObserver=", false},
		{"Developer", "?debugObserver=1", true},
	} {
		request := httptest.NewRequest(http.MethodGet, path+c.query, nil)
		if got := permitsProductionRequest(request, c.role, operation, permission); got != c.allowed {
			t.Errorf("%s %s permission: got %t want %t", c.role, c.query, got, c.allowed)
		}
	}
}
