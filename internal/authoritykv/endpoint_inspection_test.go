package authoritykv

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestEndpointHealthDoesNotDependOnOptionalDatabaseFootprint(t *testing.T) {
	for _, tc := range []struct {
		name, footprint string
		size, inUse     uint64
	}{
		{name: "current", footprint: `,"dbSize":"131072","dbSizeInUse":"98304"`, size: 131072, inUse: 98304},
		{name: "legacy"},
		{name: "invalid optional fields", footprint: `,"dbSize":{},"dbSizeInUse":"98304"`},
		{name: "inconsistent sizes", footprint: `,"dbSize":"8192","dbSizeInUse":"98304"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case readLeaderStatusPath:
					_, _ = w.Write([]byte(`{"header":{"cluster_id":"1","member_id":"2"},"leader":"2"` + tc.footprint + "}"))
				case storageMemberListPath:
					_, _ = w.Write([]byte(`{"header":{"cluster_id":"1","member_id":"2"},"members":[{"ID":"2","name":"current"}]}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			etcd, err := NewEtcd([]string{server.URL}, server.Client())
			if err != nil {
				t.Fatal(err)
			}
			report, err := etcd.InspectEndpoints(context.Background())
			if err != nil || report.Partial || report.Membership == nil || len(report.Endpoints) != 1 {
				t.Fatalf("expected an available storage member: %+v %v", report, err)
			}
			row := report.Endpoints[0]
			if !row.Responded || row.DBSize != tc.size || row.DBInUse != tc.inUse {
				t.Fatalf("unexpected storage endpoint: %+v", row)
			}
		})
	}
}
