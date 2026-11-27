package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"distributed_world_engine/internal/authority"
)

func journalArgs(endpoint string, flags ...string) []string {
	return append([]string{"journal", "-world", "test", "-space", "overworld", "-store", endpoint}, flags...)
}

func TestRunJournalCursorArguments(t *testing.T) {
	for _, opts := range [][]string{
		{"-after", "7", "-after-entity", "16", "-after-id", "ready"},
		{"-after-entity=0"},
		{"-after-id="},
		{"-cursor-mode", "-after", "7", "-after-entity", "16"},
		{"-cursor-mode", "-after", "7", "-after-id", "ready"},
		{"-cursor-mode", "-after-entity", "16", "-after-id", "ready"},
		{"-cursor-mode", "-after", "-1", "-after-entity", "16", "-after-id", "ready"},
		{"-cursor-mode", "-after", "7", "-after-entity", "0", "-after-id", "ready"},
		{"-cursor-mode", "-after", "7", "-after-entity", "16", "-after-id="},
	} {
		err := run(context.Background(), journalArgs("http://127.0.0.1:1", opts...), io.Discard, io.Discard)
		if err == nil || err.Error() != "invalid worldctl arguments" {
			t.Errorf("partial cursor arguments %q: %v", opts, err)
		}
	}
}

func journalTestEndpoint(t *testing.T, positions []authority.JournalCursor) string {
	t.Helper()
	type wireReceipt struct {
		Key      []byte `json:"key"`
		Data     []byte `json:"value"`
		Revision int64  `json:"mod_revision,string"`
	}
	part := base64.RawURLEncoding.EncodeToString
	ns := authority.Namespace("test", "overworld")
	prefix := "authority/" + part([]byte(ns)) + "/receipts/"
	rows := make([]wireReceipt, 0, len(positions))
	for _, cursor := range positions {
		key := prefix + strconv.FormatUint(uint64(cursor.Entity), 16) + "/" + part([]byte(cursor.ID))
		rows = append(rows, wireReceipt{Key: []byte(key), Data: []byte(strings.Repeat("a", 64)), Revision: cursor.Revision})
	}
	slices.SortFunc(rows, func(a, b wireReceipt) int { return bytes.Compare(a.Key, b.Key) })
	raw, err := json.Marshal(struct {
		Header map[string]string `json:"header"`
		Rows   []wireReceipt     `json:"kvs"`
	}{Header: map[string]string{"revision": "12"}, Rows: rows})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Key []byte `json:"key"`
			End []byte `json:"range_end"`
		}
		if r.Method != http.MethodPost || r.URL.Path != "/v3/kv/range" {
			t.Errorf("unexpected journal request %s %s", r.Method, r.URL.Path)
			http.Error(w, "wrong request", http.StatusBadRequest)
			return
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil || string(request.Key) != prefix || len(request.End) == 0 {
			t.Errorf("unexpected journal request range %+v %v", request, err)
			http.Error(w, "wrong range", http.StatusBadRequest)
			return
		}
		_, _ = w.Write(raw)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

type journalInterruptedWriter struct {
	bytes.Buffer
	err error
}

func (out *journalInterruptedWriter) Write(p []byte) (int, error) {
	if out.Len() != 0 {
		return 0, out.err
	}
	return out.Buffer.Write(p)
}

func decodeJournalPositions(t *testing.T, output io.Reader) []authority.JournalCursor {
	t.Helper()
	decoder := json.NewDecoder(output)
	var got []authority.JournalCursor
	for {
		var entry authority.JournalEntry
		err := decoder.Decode(&entry)
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if entry.Outcome != authority.Legacy || entry.Digest != strings.Repeat("a", 64) {
			t.Fatalf("unexpected receipt output: %+v", entry)
		}
		got = append(got, authority.JournalCursor{Revision: entry.Revision, Entity: entry.Entity, ID: entry.ID})
	}
}

func TestRunJournalCursorContinuesWithinRevisionAfterOutputFailure(t *testing.T) {
	first := authority.JournalCursor{Revision: 7, Entity: 16, ID: "escaped \"id\"\n下一条"}
	second := authority.JournalCursor{Revision: 7, Entity: 2, ID: "other"}
	third := authority.JournalCursor{Revision: 8, Entity: 3, ID: "later"}
	endpoint := journalTestEndpoint(t, []authority.JournalCursor{second, third, first})
	cause := errors.New("output stopped")
	out := &journalInterruptedWriter{err: cause}
	err := run(context.Background(), journalArgs(endpoint, "-cursor-mode", "-after", "6"), out, io.Discard)
	if !errors.Is(err, cause) {
		t.Fatalf("write failure was not returned: %v", err)
	}
	if got := decodeJournalPositions(t, &out.Buffer); !slices.Equal(got, []authority.JournalCursor{first}) {
		t.Fatalf("unexpected output before interruption: %+v", got)
	}
	const marker = "journal stopped after cursor "
	reported, found := strings.CutPrefix(err.Error(), marker)
	var last authority.JournalCursor
	if !found || json.NewDecoder(strings.NewReader(reported)).Decode(&last) != nil || last != first {
		t.Fatalf("missing exact last successful receipt in failure: %s", err)
	}

	var resumed bytes.Buffer
	err = run(context.Background(), journalArgs(endpoint, "-cursor-mode",
		"-after", strconv.FormatInt(last.Revision, 10), "-after-entity", strconv.FormatUint(uint64(last.Entity), 10), "-after-id", last.ID), &resumed, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if got := decodeJournalPositions(t, &resumed); !slices.Equal(got, []authority.JournalCursor{second, third}) {
		t.Fatalf("cursor resume skipped or duplicated a receipt: %+v", got)
	}
}

func TestRunJournalKeepsLegacyAndWholeRevisionResume(t *testing.T) {
	rows := []authority.JournalCursor{
		{Revision: 6, Entity: 1, ID: "before"},
		{Revision: 7, Entity: 2, ID: "same-a"},
		{Revision: 7, Entity: 3, ID: "same-b"},
		{Revision: 8, Entity: 4, ID: "after"},
	}
	endpoint := journalTestEndpoint(t, rows)
	var out bytes.Buffer
	err := run(context.Background(), journalArgs(endpoint), &out, io.Discard)
	if !errors.Is(err, authority.ErrJournalDuplicateRevision) || !strings.HasPrefix(err.Error(), "journal stopped after revision 6:") {
		t.Fatalf("legacy path did not report its revision cursor: %v", err)
	}
	if got := decodeJournalPositions(t, &out); !slices.Equal(got, rows[:1]) {
		t.Fatalf("legacy emitted entries after finding a duplicate revision: %+v", got)
	}
	for _, args := range [][]string{{"-after", "7"}, {"-cursor-mode", "-after", "7"}} {
		out.Reset()
		if err := run(context.Background(), journalArgs(endpoint, args...), &out, io.Discard); err != nil {
			t.Fatal(err)
		}
		if got := decodeJournalPositions(t, &out); !slices.Equal(got, rows[3:]) {
			t.Fatalf("whole revision cursor resumed within the consumed revision: %+v", got)
		}
	}
}
