package authority

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var ErrStickyFixedLayout = errors.New("durable sticky ownership requires a fixed topology")

const stickyPlacementMode = "sticky-v1"

// OpenStickyTopology installs an immutable layout and write admission marker
// in a new namespace, or opens a writer for their existing paired revision.
func OpenStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, false, false)
}

// OpenStickyTopologyWithStandbys provisions or opens a fixed layout with an
// immutable same-Cell replacement cohort. Existing coupled and sticky-v1
// worlds cannot be adopted by this opener.
func OpenStickyTopologyWithStandbys(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(standbys) == 0 {
		return nil, ErrConflict
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, false, false)
}

// OpenStickyGeometryTopologyWithStandbys provisions or opens a fresh
// namespace with owner-preserving boundary edits and same-Cell failover.
func OpenStickyGeometryTopologyWithStandbys(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(standbys) == 0 {
		return nil, ErrConflict
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, true, false)
}

// OpenStickyResizeTopology provisions or opens a namespace that can split a
// Cell and merge a drained Cell while preserving existing entity authority.
// Optional standbys cover the configured primary Cells.
func OpenStickyResizeTopology(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, true, true)
}

func openStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby, geometry, resize bool,
) (*Store, error) {
	s, err := New(kv, namespace)
	if err != nil {
		return nil, err
	}
	s.stickyGeometry, s.stickyResize = geometry, resize
	requested.StickyOwnership = true
	base, err := initialTopology(requested)
	if err != nil {
		return nil, err
	}
	modeKey := s.placementModeKey()
	keys := []string{modeKey, s.topologyKey(), s.nextIDKey()}
	modeValue := []byte(stickyPlacementMode)
	var policy *stickyStandbyPolicy
	switch {
	case len(standbys) != 0:
		policy, err = makeStickyStandbyPolicy(base, standbys)
		if err != nil {
			return nil, err
		}
		if resize {
			policy.Mode = stickyResizeStandbyMode
		} else if geometry {
			policy.Mode = stickyGeometryStandbyMode
		}
		modeValue, err = policy.descriptor()
	case resize:
		modeValue, err = stickyLayoutMarker(stickyResizeMode, base)
	case geometry:
		modeValue, err = stickyLayoutMarker(stickyGeometryMode, base)
	}
	if err != nil {
		return nil, err
	}
	s.stickyStandby = policy
	topologyWrite, err := s.topologyWrite(base)
	if err != nil {
		return nil, err
	}
	writes := []authoritykv.Write{topologyWrite, {Key: modeKey, Data: modeValue}}
	for {
		reads := exactRead{kv: kv}
		if err := reads.load(ctx, keys...); err != nil {
			return nil, err
		}
		if len(reads.values) != len(keys) {
			return nil, ErrPlacementSnapshot
		}
		live, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return nil, err
		}
		mode := reads.values[modeKey]
		if mode.Revision != 0 || live.revision != 0 {
			if mode.Revision == 0 || mode.LeaseID != 0 || !bytes.Equal(mode.Data, modeValue) ||
				!matchesStickyLayout(live, mode.Revision, base, policy, geometry, resize) {
				return nil, ErrPlacementMode
			}
			pinned, err := newStore(kv, namespace, mode.Revision)
			if err != nil {
				return nil, err
			}
			pinned.stickyStandby, pinned.stickyGeometry, pinned.stickyResize = policy, geometry, resize
			return pinned, nil
		}
		if reads.values[s.nextIDKey()].Revision != 0 {
			return nil, ErrPlacementMode
		}
		rows, _, err := authoritykv.ReadPage(ctx, kv, s.prefix, "", 1)
		if err != nil {
			return nil, err
		}
		if len(rows) != 0 {
			if _, exists, err := kv.Get(ctx, modeKey); err != nil {
				return nil, err
			} else if exists {
				continue // Another worker published the pair after the point read.
			}
			return nil, ErrPlacementMode
		}
		checks := []authoritykv.Check{s.topologyCheck(live), {Key: s.nextIDKey()}}
		_, err = s.commitTopology(ctx, checks, writes)
		if err != nil && !errors.Is(err, authoritykv.ErrResultUnknown) && !errors.Is(err, ErrPlacementMode) {
			return nil, err
		}
		if ctx.Err() != nil {
			return nil, errors.Join(ctx.Err(), err)
		}
		// Use a fresh coherent read after both a lost race and an uncertain
		// response. The CAS cannot install only one of the two keys.
	}
}

const stickyResizeMode = "sticky-resize-v1"

func matchesStickyLayout(live topologySnapshot, modeRevision int64, base mesh.Topology, policy *stickyStandbyPolicy, geometry, resize bool) bool {
	combined := geometry && policy != nil
	if !live.StickyOwnership || live.stickyGeometry != geometry || live.stickyGeometryStandby != combined ||
		live.stickyResize != resize || live.revision < modeRevision {
		return false
	}
	if live.Version == 1 || (!geometry && policy == nil) {
		return live.revision == modeRevision && live.Version == 1 && live.Bounds == base.Bounds &&
			slices.Equal(live.Assignments, base.Assignments) && slices.Equal(live.MotionBarriers, base.MotionBarriers)
	}
	if live.revision <= modeRevision || (policy != nil && !policy.authorizes(live.Topology)) {
		return false
	}
	if !geometry {
		return true
	}
	_, err := live.Layout()
	return err == nil && live.Bounds == base.Bounds && slices.Equal(live.MotionBarriers, base.MotionBarriers) &&
		(resize || combined || sameStickyOwners(live.Assignments, base.Assignments))
}
