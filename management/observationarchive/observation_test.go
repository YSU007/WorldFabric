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
	if valid.CameraSamples != 0 {
		t.Fatalf("archive without camera emitted samples: %+v", valid)
	}
	const camera = `"camera":{"Min":{"X":-281474976710656,"Y":-4},"Max":{"X":-281474976710640,"Y":4}}`
	withCamera := strings.Replace(data, `"elapsedMs":0`, `"elapsedMs":0,`+camera, 1)
	if result, err := Inspect(strings.NewReader(wrap(withCamera, withCamera))); err != nil || result.CameraSamples != 1 {
		t.Fatalf("large-coordinate camera sample was not preserved: %+v / %v", result, err)
	}
	for _, invalid := range []string{
		strings.Replace(camera, `-281474976710640`, `-281474976710656`, 1),
		strings.Replace(camera, `,"Y":-4`, "", 1),
		strings.Replace(strings.Replace(camera, `-281474976710656`, `-1.7e308`, 1), `-281474976710640`, `1.7e308`, 1),
	} {
		invalidCamera := strings.Replace(withCamera, camera, invalid, 1)
		if _, err := Inspect(strings.NewReader(wrap(invalidCamera, invalidCamera))); err == nil || !strings.Contains(err.Error(), "camera") {
			t.Fatalf("invalid camera sample accepted: %s / %v", invalid, err)
		}
	}
	const area = `"observer":{"kind":"debug","id":"1","revision":"2","sampledAt":"2026-12-04T00:00:00Z","center":{"X":0,"Y":0},"enabled":true,"shape":"rectangle","width":3,"height":2,"hysteresis":1}`
	withArea := strings.Replace(data, `"elapsedMs":0`, `"elapsedMs":0,`+area, 1)
	if result, err := Inspect(strings.NewReader(wrap(withArea, withArea))); err != nil || result.ObserverSamples != 1 {
		t.Fatalf("valid rectangular Observer area lost: %+v / %v", result, err)
	}
	memberArea := strings.TrimSuffix(area, "}") + `,"members":["2","9007199254740993"]}`
	withMembers := strings.Replace(withArea, area, memberArea, 1)
	if result, err := Inspect(strings.NewReader(wrap(withMembers, withMembers))); err != nil || result.ObserverMembershipSamples != 1 {
		t.Fatalf("exact Observer member IDs were lost: %+v / %v", result, err)
	}
	for _, ids := range []string{`["2","2"]`, `["9007199254740993","2"]`, `["02"]`, `["18446744073709551616"]`} {
		invalid := strings.Replace(withMembers, `["2","9007199254740993"]`, ids, 1)
		if _, err := Inspect(strings.NewReader(wrap(invalid, invalid))); err == nil || !strings.Contains(err.Error(), "Observer sample") {
			t.Fatalf("invalid member list %s accepted: %v", ids, err)
		}
	}
	disabled := strings.Replace(withMembers, `"enabled":true`, `"enabled":false`, 1)
	if _, err := Inspect(strings.NewReader(wrap(disabled, disabled))); err == nil || !strings.Contains(err.Error(), "Observer sample") {
		t.Fatalf("disabled Observer published members: %v", err)
	}
	badArea := strings.Replace(withArea, `"kind":"debug"`, `"kind":"player"`, 1)
	if _, err := Inspect(strings.NewReader(wrap(badArea, badArea))); err == nil || !strings.Contains(err.Error(), "Observer sample") {
		t.Fatalf("accepted rectangular MMO player area: %v", err)
	}
	mixed := strings.Replace(withArea, `"elapsedMs":250`, `"elapsedMs":250,`+strings.Replace(area, `"id":"1"`, `"id":"2"`, 1), 1)
	if _, err := Inspect(strings.NewReader(wrap(mixed, mixed))); err == nil || !strings.Contains(err.Error(), "Observer scope") {
		t.Fatalf("accepted an Observer switch: %v", err)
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

func TestInspectSpatialSnapshotsAndDeltas(t *testing.T) {
	const sample = "2026-12-04T00:00:00Z"
	const bounds = `{"Min":{"X":0,"Y":0},"Max":{"X":8,"Y":8}}`
	entry := func(kind, sequence, base, count string) string {
		t.Helper()
		payload, err := json.Marshal(map[string]any{
			"elapsedMs": 0, "receivedAt": sample, "frame": map[string]any{
				"type": "spatial-tiles", "window": map[string]int{"level": 0, "x": 0, "y": 0, "width": 1, "height": 1},
				"tileFrame": map[string]any{
					"type": kind, "streamId": "tile-stream", "sequence": sequence, "base": base,
					"page": map[string]any{
						"worldId": "world", "spaceId": "space", "instanceId": "run", "level": 0,
						"worldBounds": json.RawMessage(bounds), "topologyVersion": "1", "revision": sequence, "sampledAt": sample,
						"coverage": "complete", "consistency": "atomic-space", "logicalCount": count,
						"tiles": []map[string]any{{"x": 0, "y": 0, "logicalCount": count, "bounds": json.RawMessage(bounds)}},
					},
				},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return string(payload)
	}
	data := `{"version":"v3","type":"observation-recording","worldId":"world","instanceId":"run",
		"space":{"id":"space","topologyVersion":"1","bounds":` + bounds + `},"startedAt":"` + sample + `",
		"entries":[` + entry("snapshot", "41", "0", "1") + "," + entry("delta", "42", "41", "2") + "]}"
	check := func(version, data string) (Summary, error) {
		t.Helper()
		hash := sha256.Sum256([]byte(data))
		outer, err := json.Marshal(observationEnvelope{Version: version, Type: archiveType,
			Algorithm: "SHA-256", Digest: hex.EncodeToString(hash[:]), Data: data})
		if err != nil {
			t.Fatal(err)
		}
		return Inspect(strings.NewReader(string(outer)))
	}
	got, err := check("v3", data)
	if err != nil || got.SchemaVersion != "v3" || got.TileSnapshots != 1 || got.TileDeltas != 1 || got.Snapshots != 0 {
		t.Fatalf("unexpected spatial inspection: %+v, %v", got, err)
	}
	for label, invalid := range map[string]string{
		"delta continuity": strings.Replace(data, `"base":"41"`, `"base":"40"`, 1),
		"out of scope":     strings.Replace(data, `"spaceId":"space"`, `"spaceId":"other"`, 1),
		"tile totals":      strings.Replace(data, `"logicalCount":"2"`, `"logicalCount":"9"`, 1),
	} {
		if _, err := check("v3", invalid); err == nil {
			t.Errorf("accepted %s", label)
		}
	}
	if _, err := check("v2", data); err == nil {
		t.Error("accepted an envelope version different from the payload")
	}
}

func TestInspectActualPlayerObservation(t *testing.T) {
	const payload = `{"version":"v4","type":"observation-recording","liveSessionId":"1515676dedb91827a0bd1d35bd4f68af",
	"worldId":"live-world","instanceId":"instance","startedAt":"2026-12-09T10:00:00Z",
	"space":{"id":"overworld","bounds":{"Min":{"X":0,"Y":0},"Max":{"X":256,"Y":256}}},
	"entries":[
		{"elapsedMs":0,"receivedAt":"2026-12-09T10:00:00Z","frame":{"type":"player-observation","gap":false,
			"sample":{"actor":"7","sequence":"1","sampledAt":"2026-12-09T10:00:00Z","entered":["2"],"left":[],
				"visible":[{"id":"2","version":"3","kind":"player","position":{"X":42,"Y":17}}]}}},
		{"elapsedMs":500,"receivedAt":"2026-12-09T10:00:00.5Z","frame":{"type":"player-observation","gap":true,
			"sample":{"actor":"7","sequence":"4","sampledAt":"2026-12-09T10:00:00.5Z","entered":[],"left":["2"],"visible":[]}}}
	]}`
	check := func(input string) (Summary, error) {
		t.Helper()
		hash := sha256.Sum256([]byte(input))
		encoded, err := json.Marshal(observationEnvelope{Version: "v4", Type: archiveType, Algorithm: "SHA-256",
			Digest: hex.EncodeToString(hash[:]), Data: input})
		if err != nil {
			t.Fatal(err)
		}
		return Inspect(strings.NewReader(string(encoded)))
	}
	got, err := check(payload)
	if err != nil || got.PlayerObservations != 2 || got.DurationMS != 500 || got.WorldID != "live-world" || got.LiveSessionID == "" {
		t.Fatalf("invalid actual Player summary: %+v, %v", got, err)
	}
	for name, invalid := range map[string]string{
		"other actor":       strings.Replace(payload, `"actor":"7","sequence":"4"`, `"actor":"8","sequence":"4"`, 1),
		"unreported gap":    strings.Replace(payload, `"gap":true`, `"gap":false`, 1),
		"duplicate member":  strings.Replace(payload, `"entered":["2"]`, `"entered":["2","2"]`, 1),
		"ordinary viewport": strings.Replace(payload, `"type":"player-observation"`, `"type":"snapshot"`, 1),
	} {
		if _, err := check(invalid); err == nil {
			t.Errorf("accepted %s", name)
		}
	}
}
