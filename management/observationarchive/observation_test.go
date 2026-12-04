package observationarchive

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func TestInspectChecksChecksumAndObservationContinuity(t *testing.T) {
	const data = `{
		"version":"v2","type":"observation-recording","worldId":"world","instanceId":"run",
		"space":{"id":"space","topologyVersion":"1","bounds":{"Min":{"X":0,"Y":0},"Max":{"X":8,"Y":8}}},
		"startedAt":"2026-12-04T00:00:00Z","entries":[
			{"elapsedMs":0,"receivedAt":"2026-12-04T00:00:00Z","frame":{
				"type":"snapshot","streamId":"stream","sequence":"9007199254740993","snapshot":{
					"worldId":"world","spaceId":"space","instanceId":"run","topologyVersion":"1","sampledAt":"2026-12-04T00:00:00Z",
					"entities":[{"id":"9007199254740993"}]}}},
			{"elapsedMs":250,"receivedAt":"2026-12-04T00:00:00.250Z","frame":{
				"type":"delta","streamId":"stream","sequence":"9007199254740994","base":"9007199254740993",
				"delta":{"upsert":[],"remove":["9007199254740993"],"sampledAt":"2026-12-04T00:00:00.250Z"}}}
		]}`
	wrap := func(payload, digestPayload string) string {
		t.Helper()
		hash := sha256.Sum256([]byte(digestPayload))
		outer, err := json.Marshal(map[string]string{
			"version": "v2", "type": "observation-recording", "algorithm": "SHA-256",
			"digest": hex.EncodeToString(hash[:]), "data": payload,
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(outer)
	}
	valid, err := Inspect(strings.NewReader(wrap(data, data)))
	if err != nil || valid.Integrity != "verified" || valid.Snapshots != 1 || valid.Deltas != 1 || valid.DurationMS != 250 {
		t.Fatalf("invalid observation summary: %+v %v", valid, err)
	}
	if valid.ProfileVersion != "" {
		t.Fatalf("unversioned archive acquired a version: %+v", valid)
	}
	versioned := strings.Replace(data, `"startedAt":`, `"profile":"beacon","profileVersion":"v1","startedAt":`, 1)
	versionSummary, err := Inspect(strings.NewReader(wrap(versioned, versioned)))
	if err != nil || versionSummary.Profile != "beacon" || versionSummary.ProfileVersion != "v1" {
		t.Fatalf("declared Profile version was lost: %+v %v", versionSummary, err)
	}
	edited := strings.Replace(data, "world", "edited", 1)
	if _, err := Inspect(strings.NewReader(wrap(edited, data))); err == nil || !strings.Contains(err.Error(), "integrity") {
		t.Fatalf("tamper was not rejected: %v", err)
	}
	motion := strings.Replace(data, `"upsert":[],`, `"moves":[{"id":"1","position":{"X":0,"Y":0},"viewVersion":"1"}],"upsert":[],`, 1)
	if motion == data {
		t.Fatal("compact motion was not injected into the test archive")
	}
	if _, err := Inspect(strings.NewReader(wrap(motion, motion))); err == nil || !strings.Contains(err.Error(), "delta") {
		t.Fatalf("compact motion was accepted by the standard recording schema: %v", err)
	}
	invalid := strings.Replace(data, `"base":"9007199254740993"`, `"base":"42"`, 1)
	if _, err := Inspect(strings.NewReader(wrap(invalid, invalid))); err == nil || !strings.Contains(err.Error(), "delta") {
		t.Fatalf("broken sequence was not rejected after a correct checksum: %v", err)
	}
}
