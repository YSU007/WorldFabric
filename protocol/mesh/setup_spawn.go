package mesh

import (
	"context"
	"crypto/subtle"
	"math"
	"net/http"
	"unicode/utf8"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
)

const (
	SetupPreparePath     = "/internal/v3/setup/prepare"
	SetupSpawnPath       = "/internal/v3/setup/spawn"
	SetupProjectionPath  = "/internal/v3/setup/projection"
	MaxSetupSpawnRows    = 24
	MaxSetupSpawnPayload = 384 << 10
)

const setupAdminHeader = "X-DWE-Setup-Admin"

func AuthorizedSetup(r *http.Request, peer, admin string) bool {
	return Authorized(r, peer) && admin != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(setupAdminHeader)), []byte(admin)) == 1
}

func CallSetup(ctx context.Context, client *http.Client, endpoint, path, peer, admin string, input, output any) error {
	headers := http.Header{setupAdminHeader: []string{admin}}
	_, err := callHTTP(ctx, client, endpoint, path, peer, input, output, headers, "", nil)
	return err
}

type SetupPrepareRequest struct {
	World   foundation.WorldID `json:"world"`
	Space   foundation.SpaceID `json:"space"`
	Run     string             `json:"run"`
	Players int                `json:"players"`
	Total   int                `json:"total"`
}

type SetupPrepareResult struct {
	ClusterID uint64 `json:"cluster_id"`
}

func (r SetupPrepareRequest) Validate() error {
	if r.World == "" || r.Space == "" || !validCreationID(r.Run) || r.Players < 0 || r.Total <= r.Players || r.Total > 2_000_000 {
		return entity.ErrInvalid
	}
	return nil
}

// SetupSpawnRequest assigns consecutive IDs starting at After+1 in the
// supplied order. Repetition requires the same ordered specs.
type SetupSpawnRequest struct {
	World     foundation.WorldID  `json:"world"`
	Space     foundation.SpaceID  `json:"space"`
	Run       string              `json:"run"`
	ClusterID uint64              `json:"cluster_id"`
	After     foundation.EntityID `json:"after"`
	Specs     []entity.Spec       `json:"specs"`
}

func (r SetupSpawnRequest) Validate() error {
	if r.World == "" || r.Space == "" || !validCreationID(r.Run) || r.ClusterID == 0 ||
		len(r.Specs) == 0 || len(r.Specs) > MaxSetupSpawnRows ||
		uint64(r.After) > math.MaxUint64-uint64(len(r.Specs)) {
		return entity.ErrInvalid
	}
	for _, spec := range r.Specs {
		if spec.Validate() != nil || !utf8.ValidString(spec.Kind) || spec.Velocity != (foundation.Vec2{}) {
			return entity.ErrInvalid
		}
		for key := range spec.Components {
			if !utf8.ValidString(key) {
				return entity.ErrInvalid
			}
		}
	}
	return nil
}

type SetupSpawnResult struct {
	Through  foundation.EntityID `json:"through"`
	Revision int64               `json:"revision"`
}

type SetupProjectionRequest struct {
	World foundation.WorldID `json:"world"`
	Space foundation.SpaceID `json:"space"`
	Run   string             `json:"run"`
}

type SetupProjectionResult struct {
	Node           foundation.NodeID `json:"node"`
	Cell           foundation.CellID `json:"cell"`
	ClusterID      uint64            `json:"cluster_id"`
	SealedRevision int64             `json:"sealed_revision"`
	Revision       int64             `json:"revision"`
}
