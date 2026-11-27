package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

var testRowFences = [2]Check{{Key: "member", Revision: 3}, {Key: "topology", Revision: 2}}
var testCASRows = []RowCAS{{Key: "r/a", Revision: 4, Data: []byte("next-a")}, {Key: "r/b", Revision: 5, Data: []byte("next-b")}}

const rowSkippedAck = `{"response_txn":{"header":{},"responses":[{"response_range":{"header":{}}}]}}`
const rowAppliedAck = `{"response_txn":{"header":{},"succeeded":true,"responses":[{"response_put":{"header":{"revision":"9"}}}]}}`

func TestEtcdCompareAndPutRowsWireAndOutcomes(t *testing.T) {
	for _, test := range []struct {
		name        string
		response    string
		fencesMatch bool
		applied     []bool
		revision    int64
	}{
		{"mixed", `{"header":{"revision":"9"},"succeeded":true,"responses":[` + rowSkippedAck + "," + rowAppliedAck + `]}`, true, []bool{false, true}, 9},
		{"all skipped", `{"header":{"revision":"9"},"succeeded":true,"responses":[` + rowSkippedAck + "," + rowSkippedAck + `]}`, true, []bool{false, false}, 0},
		{"outer fence", `{"header":{"revision":"9"}}`, false, nil, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			requests := 0
			transport := scriptedEtcdRange(func(request *http.Request) (*http.Response, error) {
				requests++
				if request.Method != http.MethodPost || request.URL.Path != txnPath {
					t.Fatalf("unexpected request: %s %s", request.Method, request.URL.Path)
				}
				var wire rowCASRequest
				if err := json.NewDecoder(request.Body).Decode(&wire); err != nil {
					t.Fatal(err)
				}
				if len(wire.Success) != len(testCASRows) {
					t.Fatalf("got %d children", len(wire.Success))
				}
				for i, fence := range testRowFences {
					assertRowWireCompare(t, wire.Compare[i], fence.Key, fence.Revision)
				}
				for i, row := range testCASRows {
					child := wire.Success[i].Txn
					assertRowWireCompare(t, child.Compare[0], row.Key, row.Revision)
					put := child.Success[0].Put
					if put == nil || string(put.Key) != row.Key || string(put.Data) != string(row.Data) || put.LeaseID != 0 {
						t.Fatalf("unexpected write in child %d: %+v", i, put)
					}
					probe := child.Failure[0].Range
					if string(probe.Key) != row.Key || !probe.KeysOnly {
						t.Fatalf("unexpected failure witness in child %d: %+v", i, probe)
					}
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(test.response))}, nil
			})
			etcd := rowCASTestEtcd(t, transport)
			result, err := etcd.CompareAndPutRows(context.Background(), testRowFences, testCASRows)
			if err != nil || result.FencesMatched != test.fencesMatch || result.Revision != test.revision ||
				!slices.Equal(result.Applied, test.applied) || requests != 1 {
				t.Fatalf("result=%+v requests=%d err=%v", result, requests, err)
			}
		})
	}
}

func assertRowWireCompare(t *testing.T, observed wireCompare, key string, revision int64) {
	t.Helper()
	if string(observed.Key) != key || observed.Target != "MOD" || observed.Result != "EQUAL" ||
		observed.ModRevision != fmt.Sprint(revision) || observed.Version != "" || len(observed.Value) != 0 {
		t.Fatalf("unexpected compare: %+v", observed)
	}
}

func TestEtcdCompareAndPutRowsMalformedOrLostAckIsTerminal(t *testing.T) {
	const successPrefix = `{"header":{"revision":"9"},"succeeded":true,"responses":[`
	for _, test := range []struct {
		name   string
		status int
		body   string
		err    error
	}{
		{"omitted child", 200, successPrefix + rowAppliedAck + `]}`, nil},
		{"skipped child has a put", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{},"responses":[{"response_put":{"header":{}}}]}}]}`, nil},
		{"success lost its put", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{},"succeeded":true}}]}`, nil},
		{"child lost branch and operation", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{}}}]}`, nil},
		{"child claims skip with expected revision", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{},"responses":[{"response_range":{"header":{},"kvs":[{"key":"ci9i","mod_revision":"5"}]}}]}}]}`, nil},
		{"null bool", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{},"succeeded":null}}]}`, nil},
		{"null child", 200, successPrefix + rowAppliedAck + `,{"response_txn":null}]}`, nil},
		{"null put", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{},"succeeded":true,"responses":[{"response_put":null}]}}]}`, nil},
		{"wrong oneof", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{}},"response_range":{}}]}`, nil},
		{"duplicate oneof", 200, successPrefix + rowAppliedAck + `,{"response_txn":{"header":{}},"response_txn":{"header":{}}}]}`, nil},
		{"partial body", 200, successPrefix + rowAppliedAck, nil},
		{"outer failure has a child", 200, `{"header":{"revision":"9"},"responses":[` + rowAppliedAck + `]}`, nil},
		{"impossible committed revision", 200, `{"header":{"revision":"5"},"succeeded":true,"responses":[` + rowSkippedAck + "," + rowAppliedAck + `]}`, nil},
		{"generic gateway rejection", 404, `{"message":"proxy error"}`, nil},
		{"lost response", 0, "", io.ErrUnexpectedEOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			calls := 0
			transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
				calls++
				if test.err != nil {
					return nil, test.err
				}
				return &http.Response{StatusCode: test.status, Body: io.NopCloser(strings.NewReader(test.body))}, nil
			})
			etcd := rowCASTestEtcd(t, transport)
			result, err := etcd.CompareAndPutRows(context.Background(), testRowFences, testCASRows)
			if !errors.Is(err, ErrResultUnknown) || result.FencesMatched || result.Revision != 0 || result.Applied != nil || calls != 1 {
				t.Fatalf("ambiguous response yielded partial results or retry: %+v calls=%d err=%v", result, calls, err)
			}
		})
	}
}

func TestEtcdCompareAndPutRowsLimitsAndOverlaps(t *testing.T) {
	transport := scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
		t.Fatal("invalid request reached the backend")
		return nil, nil
	})
	etcd := rowCASTestEtcd(t, transport)
	if _, err := etcd.CompareAndPutRows(context.Background(), testRowFences, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty request error=%v", err)
	}
	for _, row := range []RowCAS{
		{testRowFences[0].Key, 4, []byte("overlap")},
		{testRowFences[1].Key, 4, []byte("overlap")},
		testCASRows[0],
		{"", 4, []byte("empty key")},
		{"r/absent", 0, []byte("missing expected revision")},
		{"r/invalid", 4, nil},
	} {
		rows := []RowCAS{testCASRows[0], row}
		if _, err := etcd.CompareAndPutRows(context.Background(), testRowFences, rows); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid row request error=%v", err)
		}
	}
	if _, err := etcd.CompareAndPutRows(context.Background(), [2]Check{testRowFences[0], testRowFences[0]}, testCASRows); !errors.Is(err, ErrInvalid) {
		t.Fatalf("overlapping guards error=%v", err)
	}
	for _, rows := range [][]RowCAS{
		make([]RowCAS, MaxRowCAS+1),
		{{Key: "r/large", Revision: 1, Data: make([]byte, maxRowCASBytes)}},
	} {
		if _, err := etcd.CompareAndPutRows(context.Background(), testRowFences, rows); !errors.Is(err, ErrTransactionLimit) {
			t.Fatalf("over-budget request error=%v", err)
		}
	}
	rejection := rowCASTestEtcd(t, scriptedEtcdRange(func(*http.Request) (*http.Response, error) {
		body := `{"code":3,"message":"etcdserver: too many operations in txn request"}`
		return &http.Response{StatusCode: http.StatusBadRequest, Body: io.NopCloser(strings.NewReader(body))}, nil
	}))
	if _, err := rejection.CompareAndPutRows(context.Background(), testRowFences, testCASRows); !errors.Is(err, ErrTransactionLimit) || errors.Is(err, ErrResultUnknown) {
		t.Fatalf("native explicit preflight rejection is not ambiguous: %v", err)
	}
}

func rowCASTestEtcd(t *testing.T, transport http.RoundTripper) *Etcd {
	t.Helper()
	e, err := NewEtcd([]string{"http://first.invalid", "http://second.invalid"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestNativeEtcdCompareAndPutRows(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a standalone etcd")
	}
	binary, err := exec.LookPath("etcd")
	if err != nil {
		t.Skip("native etcd is not installed")
	}
	addresses := reserveLocalAddresses(t, 2)
	endpoint, peer := "http://"+addresses[0], "http://"+addresses[1]
	startNativeEtcd(t, binary, t.TempDir(), endpoint, peer)
	etcd, err := NewEtcd([]string{endpoint}, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	write := func(writes ...Write) int64 {
		t.Helper()
		ok, revision, err := etcd.TransactRevision(ctx, nil, writes)
		if err != nil || !ok || revision == 0 {
			t.Fatalf("fixture write ok=%t revision=%d err=%v", ok, revision, err)
		}
		return revision
	}
	fenceRevision := write(Write{Key: "member", Data: []byte("one")}, Write{Key: "topology", Data: []byte("live")})
	fences := [2]Check{{"member", fenceRevision}, {"topology", fenceRevision}}
	rows := make([]RowCAS, MaxRowCAS)
	seed := make([]Write, len(rows))
	for i := range rows {
		key := fmt.Sprintf("entities/%03d", i)
		seed[i] = Write{Key: key, Data: []byte("old")}
		rows[i] = RowCAS{Key: key, Data: []byte("new")}
	}
	seedRevision := write(seed...)
	for i := range rows {
		rows[i].Revision = seedRevision
	}
	stale := write(Write{Key: rows[31].Key, Data: []byte("newer command")})
	flatChecks := append([]Check{}, fences[:]...)
	flatWrites := make([]Write, len(rows))
	for i, row := range rows {
		flatChecks = append(flatChecks, Check{Key: row.Key, Revision: row.Revision})
		flatWrites[i] = Write{Key: row.Key, Data: row.Data}
	}
	if ok, revision, err := etcd.TransactRevision(ctx, flatChecks, flatWrites); err != nil || ok || revision != 0 {
		t.Fatalf("flat transaction did not reject the whole stale cohort: ok=%t revision=%d err=%v", ok, revision, err)
	}
	result, err := etcd.CompareAndPutRows(ctx, fences, rows)
	if err != nil || !result.FencesMatched || result.Revision <= stale || len(result.Applied) != len(rows) {
		t.Fatalf("native mixed result=%+v err=%v", result, err)
	}
	stored, err := etcd.List(ctx, "entities/")
	if err != nil || len(stored) != len(rows) {
		t.Fatalf("inspect native rows: count=%d err=%v", len(stored), err)
	}
	for i, value := range stored {
		shouldMove := i != 31
		wantBytes, wantRevision := "new", result.Revision
		if !shouldMove {
			wantBytes, wantRevision = "newer command", stale
		}
		if result.Applied[i] != shouldMove || value.Key != rows[i].Key || string(value.Data) != wantBytes || value.Revision != wantRevision {
			t.Fatalf("row %d mismatch: %+v", i, value)
		}
	}
	skipped, err := etcd.CompareAndPutRows(ctx, fences, rows)
	if err != nil || !skipped.FencesMatched || skipped.Revision != 0 || !slices.Equal(skipped.Applied, make([]bool, len(rows))) {
		t.Fatalf("repeating original compare should skip all: %+v err=%v", skipped, err)
	}
	for i := range rows {
		rows[i].Revision = stored[i].Revision
		rows[i].Data = []byte("never with stale fence")
	}
	for i := range fences {
		newFence := write(Write{Key: fences[i].Key, Data: []byte("replacement")})
		rejected, err := etcd.CompareAndPutRows(ctx, fences, rows[:2])
		if err != nil || rejected.FencesMatched || rejected.Applied != nil || rejected.Revision != 0 {
			t.Fatalf("stale shared fence admitted writes: %+v err=%v", rejected, err)
		}
		fences[i].Revision = newFence
	}
	unchanged, err := etcd.GetMany(ctx, []string{rows[0].Key, rows[1].Key})
	if err != nil || len(unchanged) != 2 || unchanged[0].Revision != stored[0].Revision || unchanged[1].Revision != stored[1].Revision {
		t.Fatalf("stale outer compare modified canonical rows: %+v err=%v", unchanged, err)
	}
	testNativeLostRowAck(t, ctx, etcd, endpoint, fences, rows[:2], stale)
}

func testNativeLostRowAck(t *testing.T, ctx context.Context, etcd *Etcd, endpoint string, fences [2]Check, rows []RowCAS, stale int64) {
	t.Helper()
	rows = slices.Clone(rows)
	rows[0].Data = []byte("applied with lost ack")
	rows[1].Revision = stale
	calls := 0
	drop := scriptedEtcdRange(func(request *http.Request) (*http.Response, error) {
		calls++
		response, err := http.DefaultTransport.RoundTrip(request)
		if err != nil {
			return nil, err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("cannot drop a successful real acknowledgement: HTTP %d", response.StatusCode)
		}
		if _, err := io.Copy(io.Discard, response.Body); err != nil {
			return nil, err
		}
		return nil, io.ErrUnexpectedEOF
	})
	sender, err := NewEtcd([]string{endpoint}, &http.Client{Transport: drop})
	if err != nil {
		t.Fatal(err)
	}
	unknown, err := sender.CompareAndPutRows(ctx, fences, rows)
	if !errors.Is(err, ErrResultUnknown) || unknown.Applied != nil || unknown.FencesMatched || unknown.Revision != 0 || calls != 1 {
		t.Fatalf("lost native ACK leaked evidence or retried: %+v calls=%d err=%v", unknown, calls, err)
	}
	current, err := etcd.GetMany(ctx, []string{rows[0].Key, rows[1].Key})
	if err != nil || len(current) != 2 || current[0].Revision <= rows[0].Revision || string(current[0].Data) != "applied with lost ack" ||
		current[1].Revision != rows[0].Revision || string(current[1].Data) != "new" {
		t.Fatalf("unknown receipt misrepresented actual committed subset: %+v err=%v", current, err)
	}
}
