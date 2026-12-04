package load

import (
	"context"
	"errors"
	"strconv"
	"time"

	"distributed_world_engine/engine/foundation"
	v1 "distributed_world_engine/management/v1"
)

func observeStream(ctx context.Context, client StreamClient, config Config, caps v1.Capabilities, progress *phaseProgress) (result viewportStats) {
	bounds := observationBounds(config)
	entities := map[foundation.EntityID]v1.Entity{}
	var sequence uint64
	var streamID string
	err := client.Stream(ctx, caps, bounds, config.Visible, func(frame v1.Frame, bytes int) error {
		if frame.StreamID == "" || sequence+1 != frame.Sequence ||
			streamID != "" && frame.StreamID != streamID {
			return errors.New("Studio observation changed stream identity or sequence")
		}
		var sampledAt time.Time
		switch {
		case frame.Type == "snapshot" && frame.Snapshot != nil:
			snapshot := frame.Snapshot
			if snapshot.InstanceID != caps.InstanceID || snapshot.WorldID != caps.WorldID ||
				snapshot.SpaceID != caps.Spaces[0].ID || snapshot.TotalEntities == nil ||
				*snapshot.TotalEntities != config.Entities || snapshot.Next != 0 ||
				len(snapshot.Entities) != config.Visible {
				return errors.New("Studio snapshot did not contain the expected world and complete viewport")
			}
			clear(entities)
			for _, entity := range snapshot.Entities {
				entities[entity.ID] = entity
			}
			sampledAt = snapshot.SampledAt
			result.snapshots++
		case frame.Type == "delta" && frame.Delta != nil && sequence != 0 && frame.Base == sequence:
			delta := frame.Delta
			if delta.Partial || delta.TotalEntities == nil || *delta.TotalEntities != config.Entities {
				return errors.New("Studio delta reported a partial or mismatched viewport")
			}
			for _, id := range delta.Remove {
				entityID, err := strconv.ParseUint(id, 10, 64)
				if err != nil {
					return errors.New("Studio delta contains an invalid removed entity ID")
				}
				delete(entities, foundation.EntityID(entityID))
			}
			for _, entity := range delta.Upsert {
				entities[entity.ID] = entity
			}
			for _, move := range delta.Moves {
				entity, exists := entities[move.ID]
				if !exists {
					return errors.New("Studio motion refers to an unknown entity")
				}
				entity.Position, entity.Version, entity.ViewVersion = move.Position, move.Version, move.ViewVersion
				entities[move.ID] = entity
			}
			sampledAt = delta.SampledAt
			result.deltas++
		default:
			return errors.New("Studio did not publish a valid observation frame")
		}
		if len(entities) != config.Visible || sampledAt.IsZero() {
			return errors.New("Studio did not publish the expected visible entity count or sampling time")
		}
		for id, entity := range entities {
			if id == 0 || id > foundation.EntityID(config.Visible) || entity.AuthorityCell != "bench-cell" {
				return errors.New("Studio viewport disagrees with the expected entity or authority")
			}
		}
		streamID, sequence = frame.StreamID, frame.Sequence
		result.views++
		result.bytes += uint64(bytes)
		lag := time.Since(sampledAt)
		if lag <= 0 || bytes <= 0 {
			return errors.New("Studio stream sample has an invalid measurement")
		}
		result.timings = append(result.timings, lag.Nanoseconds())
		progress.sample()
		return nil
	})
	if ctx.Err() == nil || !errors.Is(err, ctx.Err()) {
		result.err = err
	}
	return
}
