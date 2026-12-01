package authority

import (
	"bytes"
	"context"
	"encoding/json"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// OpenExistingMotionPageTopology opens a published compact namespace without
// provisioning it. The returned Store pins the persisted write fence.
func OpenExistingMotionPageTopology(ctx context.Context, kv authoritykv.Store, namespace string) (*Store, error) {
	store, err := New(kv, namespace)
	if err != nil {
		return nil, err
	}
	modeKey := store.placementModeKey()
	keys := []string{modeKey, store.topologyKey()}
	reads := exactRead{kv: kv}
	if err := reads.load(ctx, keys...); err != nil {
		return nil, err
	}
	if len(reads.values) != len(keys) {
		return nil, ErrPlacementSnapshot
	}
	marker := reads.values[modeKey]
	var descriptor struct {
		stickyStandbyPolicy
		Initial mesh.Topology `json:"initial"`
	}
	if marker.Revision == 0 || json.Unmarshal(marker.Data, &descriptor) != nil {
		return nil, ErrPlacementMode
	}
	var base mesh.Topology
	var expected []byte
	var standby *stickyStandbyPolicy
	switch descriptor.Mode {
	case stickyMotionPageMode, stickyMotionPageGuardMode, stickyMotionPageGuardWireV2Mode, stickyMotionPageGuardWideMode,
		stickyMotionPageGuardWideRosterMode, stickyMotionPageGuardWideCompactReceiptMode, stickyMotionPageGuardWideLosslessMode,
		stickyMotionPageGuardWideRelativeMode:
		base, err = initialTopology(descriptor.Initial)
		if err == nil {
			expected, err = stickyLayoutMarker(descriptor.Mode, base)
		}
	case stickyMotionPageStandbyMode, stickyMotionPageGuardWireV2StandbyMode, stickyMotionPageGuardWideStandbyMode,
		stickyMotionPageGuardWideRosterStandbyMode, stickyMotionPageGuardWideCompactReceiptStandbyMode,
		stickyMotionPageGuardWideLosslessStandbyMode, stickyMotionPageGuardWideRelativeStandbyMode:
		shape := mesh.Topology{Bounds: descriptor.Bounds, Assignments: descriptor.Primaries,
			MotionBarriers: descriptor.MotionBarriers, StickyOwnership: true}
		base, err = initialTopology(shape)
		if err != nil || len(descriptor.Standbys) == 0 {
			return nil, ErrPlacementMode
		}
		standby, err = makeStickyStandbyPolicy(base, descriptor.Standbys)
		if err == nil {
			standby.Mode = descriptor.Mode
			expected, err = standby.descriptor()
		}
	default:
		return nil, ErrPlacementMode
	}
	if err != nil || marker.LeaseID != 0 || !bytes.Equal(marker.Data, expected) {
		return nil, ErrPlacementMode
	}
	store, err = newStore(kv, namespace, marker.Revision)
	if err != nil {
		return nil, err
	}
	store.stickyMotionPage, store.stickyStandby = true, standby
	live, err := store.readTopology(ctx, reads.get)
	if err != nil {
		return nil, err
	}
	if !store.matchesStickyLayout(live, marker.Revision, base) {
		return nil, ErrPlacementMode
	}
	pages, err := newMotionPageStore(kv, store.prefix)
	if err != nil {
		return nil, err
	}
	switch descriptor.Mode {
	case stickyMotionPageGuardWideRelativeMode, stickyMotionPageGuardWideRelativeStandbyMode:
		if len(base.MotionBarriers) != 0 || len(live.MotionBarriers) != 0 {
			return nil, ErrPlacementMode
		}
		store.compactVelocityReceipts, store.stickyMotionRosterStamp = true, true
		pages.enableRelativePages(store.prefix, base.Bounds)
	case stickyMotionPageGuardWideLosslessMode, stickyMotionPageGuardWideLosslessStandbyMode:
		store.compactVelocityReceipts, store.stickyMotionRosterStamp = true, true
		pages.enableLosslessPages(store.prefix)
	case stickyMotionPageGuardWideCompactReceiptMode, stickyMotionPageGuardWideCompactReceiptStandbyMode:
		store.compactVelocityReceipts, store.stickyMotionRosterStamp = true, true
		pages.enableWidePages(store.prefix)
	case stickyMotionPageGuardWideRosterMode, stickyMotionPageGuardWideRosterStandbyMode:
		store.stickyMotionRosterStamp = true
		pages.enableWidePages(store.prefix)
	case stickyMotionPageGuardWideMode, stickyMotionPageGuardWideStandbyMode:
		pages.enableWidePages(store.prefix)
	case stickyMotionPageGuardWireV2Mode, stickyMotionPageGuardWireV2StandbyMode:
		pages.wireV2 = true
		pages.enableBaseGuards(store.prefix)
	case stickyMotionPageGuardMode:
		pages.enableBaseGuards(store.prefix)
	}
	store.motionPages, store.kv = pages, pages
	return store, nil
}
