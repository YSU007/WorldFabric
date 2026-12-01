package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"testing"
)

func TestEtcdIdentifiedPrefixRejectsClusterChangeDuringContinuationOrRestart(t *testing.T) {
	type step struct {
		cluster  json.Number
		key      string
		cursor   string
		revision int64
		pin      int64
		more     bool
	}
	first := step{cluster: "111", key: "p/a", cursor: "p/", revision: 100, more: true}
	compacted := step{cursor: "p/a\x00", pin: 100}
	cases := []struct {
		name string
		read []step
		err  error
	}{
		{"continuation", []step{first, {cluster: "222", key: "p/b", cursor: "p/a\x00", pin: 100, revision: 130}}, ErrClusterChanged},
		{"after restart", []step{first, compacted, {cluster: "222", key: "p/c", cursor: "p/", revision: 130}}, ErrClusterChanged},
		{"missing", []step{first, {key: "p/b", cursor: "p/a\x00", pin: 100, revision: 130}}, ErrUnavailable},
		{"same cluster restart", []step{first, compacted, {cluster: "111", key: "p/c", cursor: "p/", revision: 130}}, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			call := 0
			backend, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: scriptedEtcdRange(
				func(req *http.Request) (*http.Response, error) {
					if call >= len(tc.read) {
						t.Fatal("unexpected range request")
					}
					got := tc.read[call]
					call++
					var request rangeRequest
					if req.URL.Path != rangePath || json.NewDecoder(req.Body).Decode(&request) != nil ||
						request.Revision != got.pin || string(request.Key) != got.cursor || request.Limit != 1 || request.Order != "ASCEND" {
						t.Fatalf("incorrect identified cursor: %+v", request)
					}
					if got.revision == 0 {
						return mixedHTTPReply(http.StatusBadRequest, `{"code":11,"message":"etcdserver: mvcc: required revision has been compacted"}`), nil
					}
					reply := rangeResponse{Header: responseHeader{Revision: got.revision, ClusterID: got.cluster}, More: got.more,
						Values: []wireValue{{Key: []byte(got.key), Revision: 90}}}
					raw, err := json.Marshal(reply)
					if err != nil {
						t.Fatal(err)
					}
					return mixedHTTPReply(http.StatusOK, string(raw)), nil
				},
			)})
			if err != nil {
				t.Fatal(err)
			}
			result, err := backend.ListIdentifiedPrefix(context.Background(), "p/", 1)
			if call != len(tc.read) || !errors.Is(err, tc.err) {
				t.Fatalf("not all expected pages observed: calls=%d result=%+v err=%v", call, result, err)
			}
			if tc.err != nil {
				if result.Values != nil || result.Revision != 0 || result.ClusterID != 0 || result.MemberID != 0 {
					t.Fatalf("failed proof exposed a partial result: %+v", result)
				}
				return
			}
			if result.ClusterID != 111 || result.MemberID != 0 || result.Revision != 130 || !slices.Equal(keys(result.Values), []string{"p/c"}) {
				t.Fatalf("restart mixed snapshots: %+v", result)
			}
		})
	}
}

func TestEtcdIdentifiedExactUsesOnlyOuterMemberID(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		member      uint64
		invalid     bool
	}{
		{name: "legacy"},
		{name: "quoted uint64", field: `,"member_id":"18446744073709551615"`, member: ^uint64(0)},
		{name: "numeric uint64", field: `,"member_id":18446744073709551615`, member: ^uint64(0)},
		{name: "zero", field: `,"member_id":"0"`, invalid: true},
		{name: "negative", field: `,"member_id":-1`, invalid: true},
		{name: "overflow", field: `,"member_id":"18446744073709551616"`, invalid: true},
		{name: "float", field: `,"member_id":1.0`, invalid: true},
		{name: "null", field: `,"member_id":null`, invalid: true},
		{name: "boolean", field: `,"member_id":true`, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(`{"header":{"cluster_id":"47","revision":"130"` + tc.field +
				`},"succeeded":true,"responses":[{"response_range":{"header":{"member_id":"19"},` +
				`"kvs":[{"key":"YQ==","mod_revision":"90"}]}}]}`)
			result, err := decodeExactRead(raw, []string{"a"}, 0, true)
			if tc.invalid {
				if !errors.Is(err, ErrUnavailable) || result.Values != nil || result.MemberID != 0 {
					t.Fatalf("malformed member yielded a proof: %+v %v", result, err)
				}
			} else if err != nil || result.MemberID != tc.member || result.ClusterID != 47 ||
				result.Revision != 130 || !slices.Equal(keys(result.Values), []string{"a"}) {
				t.Fatalf("incorrect exact read identity: %+v %v", result, err)
			}
			ordinary, err := decodeExactRead(raw, []string{"a"}, 0, false)
			if err != nil || ordinary.MemberID != 0 || !slices.Equal(keys(ordinary.Values), []string{"a"}) {
				t.Fatalf("identity metadata changed the ordinary exact read: %+v %v", ordinary, err)
			}
		})
	}
}

func TestEtcdIdentifiedExactUsesSameTxnAndReturnsUnsignedCluster(t *testing.T) {
	ctx := context.Background()
	for _, cluster := range []string{`"cluster_id":"18446744073709551615",`, "", `"cluster_id":"0",`} {
		requests := 0
		backend, err := NewEtcd([]string{"http://127.0.0.1:1"}, &http.Client{Transport: scriptedEtcdRange(
			func(req *http.Request) (*http.Response, error) {
				requests++
				var request txnRequest
				if req.URL.Path != txnPath || json.NewDecoder(req.Body).Decode(&request) != nil ||
					len(request.Compare) != 0 || len(request.Success) != 2 || len(request.Failure) != 0 ||
					string(request.Success[0].Range.Key) != "a" || string(request.Success[1].Range.Key) != "b" {
					t.Fatalf("identification changed the exact read: %+v", request)
				}
				return mixedHTTPReply(http.StatusOK, `{"header":{`+cluster+`"revision":"130"},"succeeded":true,"responses":[{"response_range":{"kvs":[{"key":"YQ==","mod_revision":"90"}]}},{"response_range":{}}]}`), nil
			},
		)})
		if err != nil {
			t.Fatal(err)
		}
		ordered := []string{"a", "b"}
		result, err := backend.GetManyWithIdentity(ctx, ordered)
		if cluster == `"cluster_id":"18446744073709551615",` {
			if err != nil || result.ClusterID != ^uint64(0) || result.Revision != 130 ||
				!slices.Equal(keys(result.Values), []string{"a"}) || result.Values[0].Revision != 90 {
				t.Fatalf("exact response lost cluster or key revision: %+v %v", result, err)
			}
		} else if !errors.Is(err, ErrUnavailable) || result.Values != nil {
			t.Fatalf("unidentified exact response exposed rows: %+v %v", result, err)
		}
		rows, err := backend.GetMany(ctx, ordered)
		if err != nil || !slices.Equal(keys(rows), []string{"a"}) || requests != 2 {
			t.Fatalf("legacy exact response behavior changed: %+v, requests=%d, err=%v", rows, requests, err)
		}
	}
}
