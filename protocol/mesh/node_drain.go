package mesh

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"

	"distributed_world_engine/engine/foundation"
)

// NodeDrainRequest identifies one source Cell to retire into a neighboring
// active Cell in the exact topology version confirmed by the operator.
type NodeDrainRequest struct {
	RequestID       string            `json:"requestId"`
	ExpectedVersion uint64            `json:"expectedVersion,string"`
	SourceNode      foundation.NodeID `json:"sourceWorker"`
	SourceCell      foundation.CellID `json:"sourceCell"`
	TargetNode      foundation.NodeID `json:"targetWorker"`
	TargetCell      foundation.CellID `json:"targetCell"`
}

func (r NodeDrainRequest) Valid() bool {
	for _, id := range [...]string{r.RequestID, string(r.SourceNode), string(r.SourceCell), string(r.TargetNode), string(r.TargetCell)} {
		if id == "" || len(id) > 64 || strings.IndexFunc(id, func(c rune) bool {
			return !(c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c == '-' || c == '_' || c == '.')
		}) != -1 {
			return false
		}
	}
	return r.ExpectedVersion > 0 && r.ExpectedVersion < math.MaxUint64 && r.SourceNode != r.TargetNode && r.SourceCell != r.TargetCell
}

// ChangeID binds retries to their confirmed topology version and Cell pair.
func (r NodeDrainRequest) ChangeID() string {
	data, _ := json.Marshal(r)
	digest := sha256.Sum256(data)
	return "node-drain-" + hex.EncodeToString(digest[:])
}
