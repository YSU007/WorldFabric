package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"distributed_world_engine/internal/authority"
)

func TestRunReceiptInspectionReadsOnlySelectedKeys(t *testing.T) {
	part := func(text string) string { return base64.RawURLEncoding.EncodeToString([]byte(text)) }
	prefix := "authority/" + part(authority.Namespace("world", "overworld")) + "/receipts/"
	keys := []string{prefix + "2a/" + part("command:legacy"), prefix + "2b/" + part("command:missing")}
	digest := strings.Repeat("a", 64)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		call := calls.Add(1)
		var request struct {
			Compare []json.RawMessage              `json:"compare"`
			Success []map[string]map[string][]byte `json:"success"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v3/kv/txn" || json.NewDecoder(r.Body).Decode(&request) != nil ||
			len(request.Compare) != 0 || len(request.Success) != len(keys) {
			t.Error("expected one read-only receipt transaction")
			http.Error(w, "wrong transaction", http.StatusBadRequest)
			return
		}
		for i, op := range request.Success {
			read := op["request_range"]
			if len(op) != 1 || len(read) != 1 || string(read["key"]) != keys[i] {
				t.Errorf("not an exact receipt key at selection %d", i+1)
				http.Error(w, "wrong key", http.StatusBadRequest)
				return
			}
		}
		header := `"cluster_id":"18446744073709551615","revision":"10"`
		if call == 2 {
			header += `,"member_id":"9223372036854775809"`
		}
		response := `{"header":{` + header + `},"succeeded":true,"responses":[` +
			`{"response_range":{"kvs":[{"key":"` + base64.StdEncoding.EncodeToString([]byte(keys[0])) +
			`","value":"` + base64.StdEncoding.EncodeToString([]byte(digest)) + `","mod_revision":"6"}]}},{"response_range":{}}]}`
		_, _ = io.WriteString(w, response)
	}))
	defer server.Close()
	base := []string{"inspect-receipts", "-world", "world", "-space", "overworld", "-store", server.URL}
	for _, bad := range [][]string{nil, {"-receipt", "command:missing"}, {"-receipt", "42:"},
		{"-receipt", "42:command:legacy", "-receipt", "42:command:legacy"}} {
		if err := run(context.Background(), append(base, bad...), io.Discard, io.Discard); err == nil {
			t.Errorf("invalid selectors accepted: %v", bad)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid selectors reached the backend %d times", calls.Load())
	}
	var output bytes.Buffer
	if err := run(context.Background(), append(base, "-receipt", "42:command:legacy", "-receipt", "43:command:missing"),
		&output, io.Discard); err != nil || calls.Load() != 1 {
		t.Fatalf("receipt inspection returned %v after %d calls", err, calls.Load())
	}
	want := `{"world":"world","space":"overworld","cluster_id":"18446744073709551615","snapshot_revision":10,"receipts":[` +
		`{"entity":42,"id":"command:legacy","found":true,"revision":6,"outcome":"legacy","digest":"` + digest +
		`"},{"entity":43,"id":"command:missing","found":false}]}`
	if strings.TrimSpace(output.String()) != want {
		t.Fatalf("unexpected receipt evidence: %s", output.String())
	}
	output.Reset()
	if err := run(context.Background(), append(base, "-receipt", "42:command:legacy", "-receipt", "43:command:missing"),
		&output, io.Discard); err != nil || calls.Load() != 2 {
		t.Fatalf("identified receipt inspection returned %v after %d total calls", err, calls.Load())
	}
	want = strings.Replace(want, `"snapshot_revision"`, `"member_id":"9223372036854775809","snapshot_revision"`, 1)
	if strings.TrimSpace(output.String()) != want {
		t.Fatalf("unexpected member-identified receipt evidence: %s", output.String())
	}
}
