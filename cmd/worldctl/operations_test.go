package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authority"
	"distributed_world_engine/protocol/mesh"
)

func operationArgs(endpoint string, flags ...string) []string {
	return append([]string{"inspect-operations", "-world", "test", "-space", "overworld", "-store", endpoint}, flags...)
}

func TestRunInspectionReadsOneTransactionAndRedacts(t *testing.T) {
	const id = 42
	position, velocity := foundation.Vec2{X: 2, Y: -1}, foundation.Vec2{X: 0.5, Y: -2}
	component := entity.Component{Data: []byte("private component bytes")}
	state := entity.Snapshot{ID: id, Version: 6, ViewVersion: 5, Spec: entity.Spec{
		Kind: "player", Position: position, Velocity: velocity,
		Components: map[string]entity.Component{"private key": component},
	}}
	record := authority.Record{
		Authority: mesh.Authority{Entity: id, Cell: "west", Node: "worker-1", Epoch: 3,
			Incarnation: "private incarnation", Endpoint: "https://private-worker.example"},
		Fencing: "private fence", State: state,
	}
	published := mesh.Topology{Version: 3, GeometryVersion: 2, Bounds: foundation.Bounds{
		Min: foundation.Vec2{Y: -10}, Max: foundation.Vec2{X: 10, Y: 10},
	}}
	published.Assignments = []mesh.Assignment{{Cell: "west", Node: "worker-1", Bounds: published.Bounds}}
	receipt := authority.JournalEntry{
		Entity: id, ID: "finished/并发", Digest: strings.Repeat("a", 64),
		Outcome: authority.Applied, Owner: "previous-worker", Epoch: 2, Version: 4, ViewVersion: 3,
		Effect: &entity.Command{Target: id, Kind: entity.SetComponent, Key: "secret effect", Component: component},
	}
	encode := func(value any) []byte {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	part := func(raw string) string { return base64.RawURLEncoding.EncodeToString([]byte(raw)) }
	prefix := "authority/" + part(authority.Namespace("test", "overworld")) + "/"
	type wireRow struct {
		Key      []byte `json:"key"`
		Data     []byte `json:"value"`
		Revision int64  `json:"mod_revision,string"`
	}
	rows := []wireRow{
		{Key: []byte(prefix + "records/2a"), Data: encode(record), Revision: 12},
		{Key: []byte(prefix + "topology"), Data: encode(published), Revision: 11},
		{Key: []byte(prefix + "receipts/2a/" + part("missing"))},
		{Key: []byte(prefix + "receipts/2a/" + part(receipt.ID)), Data: encode(receipt), Revision: 10},
	}
	type responseRange struct {
		Rows []wireRow `json:"kvs,omitempty"`
	}
	type responseOperation struct {
		Range responseRange `json:"response_range"`
	}
	responses := make([]responseOperation, len(rows))
	for i, row := range rows {
		if row.Revision > 0 {
			responses[i].Range.Rows = []wireRow{row}
		}
	}
	reply := func(count int) []byte {
		return encode(struct {
			Header    map[string]string   `json:"header"`
			Succeeded bool                `json:"succeeded"`
			Responses []responseOperation `json:"responses"`
		}{Header: map[string]string{"revision": "13"}, Succeeded: true, Responses: responses[:count]})
	}
	operationReply, placementReply := reply(len(rows)), reply(2)
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request struct {
			Compare []json.RawMessage              `json:"compare"`
			Success []map[string]map[string][]byte `json:"success"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v3/kv/txn" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			len(request.Compare) != 0 || (len(request.Success) != len(rows) && len(request.Success) != 2) {
			t.Error("expected one read-only transaction")
			http.Error(w, "wrong transaction", http.StatusBadRequest)
			return
		}
		for i, op := range request.Success {
			read := op["request_range"]
			if len(op) != 1 || len(read) != 1 || !bytes.Equal(read["key"], rows[i].Key) {
				t.Errorf("operation %d is not an exact range: %+v", i, op)
				http.Error(w, "wrong range", http.StatusBadRequest)
				return
			}
		}
		response := operationReply
		if len(request.Success) == 2 {
			response = placementReply
		}
		_, _ = w.Write(response)
	}))
	defer server.Close()
	var output bytes.Buffer
	err := run(context.Background(), operationArgs(server.URL, "-entity", "42", "-operation", "missing", "-operation", receipt.ID),
		&output, io.Discard)
	if err != nil || calls.Load() != 1 {
		t.Fatalf("inspection returned %v after %d calls", err, calls.Load())
	}
	want := `{
		"entity":42,"node":"worker-1","cell":"west","epoch":3,"record_revision":12,
		"version":6,"view_version":5,"deleted":false,"position":{"X":2,"Y":-1},"velocity":{"X":0.5,"Y":-2},
		"receipts":[{"id":"missing","found":false},{"id":"finished/并发","found":true,"revision":10,"outcome":"applied",
			"owner":"previous-worker","epoch":2,"version":4,"view_version":3}]
	}`
	var actual, expected any
	if json.Unmarshal(output.Bytes(), &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil || !reflect.DeepEqual(actual, expected) {
		t.Fatalf("unexpected evidence or fields: %s", output.String())
	}
	output.Reset()
	err = run(context.Background(), []string{"inspect-placement", "-world", "test", "-space", "overworld",
		"-store", server.URL, "-entity", "42"}, &output, io.Discard)
	if err != nil || calls.Load() != 2 {
		t.Fatalf("placement inspection returned %v after %d total calls", err, calls.Load())
	}
	want = `{"entity":42,"owner_node":"worker-1","owner_cell":"west","epoch":3,"record_revision":12,"deleted":false,
		"spatial_cell":"west","geometry_version":2,"topology_revision":11}`
	if json.Unmarshal(output.Bytes(), &actual) != nil || json.Unmarshal([]byte(want), &expected) != nil ||
		!reflect.DeepEqual(actual, expected) {
		t.Fatalf("unexpected placement evidence or fields: %s", output.String())
	}
}

func TestRunInspectOperationsRejectsIncompleteAndDuplicateSelections(t *testing.T) {
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	for _, options := range [][]string{
		{"-operation", "zero"},
		{"-entity", "42"},
		{"-entity", "42", "-operation="},
		{"-entity", "42", "-operation", "repeat", "-operation", "repeat"},
	} {
		var output bytes.Buffer
		if err := run(context.Background(), operationArgs(server.URL, options...), &output, io.Discard); err == nil || output.Len() != 0 {
			t.Fatalf("invalid selection produced evidence: %v %q", err, output.String())
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid selections attempted %d storage calls", calls.Load())
	}
}
