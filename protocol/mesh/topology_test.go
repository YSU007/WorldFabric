package mesh

import (
	"encoding/json"
	"testing"
)

func TestTopologyEffectiveGeometryVersion(t *testing.T) {
	var legacy Topology
	if err := json.Unmarshal([]byte(`{"version":7}`), &legacy); err != nil || legacy.EffectiveGeometryVersion() != 7 {
		t.Fatalf("legacy topology did not inherit its routing version: %+v %v", legacy, err)
	}
	published := Topology{Version: 8, GeometryVersion: 7}
	data, err := json.Marshal(published)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Topology
	if err := json.Unmarshal(data, &decoded); err != nil || decoded.Version != 8 || decoded.EffectiveGeometryVersion() != 7 {
		t.Fatalf("separate geometry version did not survive JSON round trip: %+v %v", decoded, err)
	}
}
