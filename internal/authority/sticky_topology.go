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

type stickyTopologyMode uint8

const (
	fixedStickyTopology stickyTopologyMode = iota
	editableStickyTopology
	resizableStickyTopology
	balancedStickyTopology
	motionPageStickyTopology
	motionPageGuardStickyTopology
	motionPageGuardWireV2StickyTopology
	motionPageGuardWideStickyTopology
	motionPageGuardWideRosterStickyTopology
	motionPageGuardWideCompactReceiptStickyTopology
	motionPageGuardWideLosslessStickyTopology
	motionPageGuardWideRelativeStickyTopology
)

// OpenStickyTopology installs an immutable layout and write admission marker
// in a new namespace, or opens a writer for their existing paired revision.
func OpenStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, fixedStickyTopology)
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
	return openStickyTopology(ctx, kv, namespace, requested, standbys, fixedStickyTopology)
}

// OpenStickyGeometryTopologyWithStandbys provisions or opens a fresh
// namespace with owner-preserving boundary edits and same-Cell failover.
func OpenStickyGeometryTopologyWithStandbys(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(standbys) == 0 {
		return nil, ErrConflict
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, editableStickyTopology)
}

// OpenStickyResizeTopology provisions or opens a namespace that can split a
// Cell and merge a drained Cell while preserving existing entity authority.
// Optional standbys cover the configured primary Cells.
func OpenStickyResizeTopology(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, resizableStickyTopology)
}

// OpenStickyBalanceTopology provisions a distinct placement namespace so
// every Writer observes admitted drains before creating or importing authority.
func OpenStickyBalanceTopology(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, balancedStickyTopology)
}

// OpenStickyMotionPageTopology opens a dedicated compact-record namespace
// with fixed sticky ownership. The initial layout and record format are
// pinned together, and a legacy namespace cannot be adopted.
func OpenStickyMotionPageTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, motionPageStickyTopology)
}

// OpenStickyMotionPageGuardTopology pins the page-guard write format in a new
// fixed layout. Old compact writers cannot join this namespace.
func OpenStickyMotionPageGuardTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, motionPageGuardStickyTopology)
}

// OpenStickyMotionPageGuardTopologyV2 provisions or opens guarded motion
// with the lossless V2 page format in a separately fenced namespace.
func OpenStickyMotionPageGuardTopologyV2(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, nil, motionPageGuardWireV2StickyTopology)
}

// OpenStickyMotionPageGuardTopologyV2WithStandbys pins guarded V2 and the
// same-Cell replacement roster under their own placement descriptor.
func OpenStickyMotionPageGuardTopologyV2WithStandbys(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(standbys) == 0 {
		return nil, ErrConflict
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWireV2StickyTopology)
}

// OpenStickyMotionPageGuardTopologyV2Wide pins 512-ID guarded V2 cohorts.
// The optional same-Cell roster is part of the persisted placement mode.
func OpenStickyMotionPageGuardTopologyV2Wide(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWideStickyTopology)
}

// OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp pins wide guarded
// pages and atomic work-roster stamps. The namespace must have started in this mode.
func OpenStickyMotionPageGuardTopologyV2WideWithRosterStamp(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWideRosterStickyTopology)
}

// OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts pins wide
// guarded pages, atomic roster stamps and compact velocity receipts together.
// An existing namespace with another placement descriptor cannot be adopted.
func OpenStickyMotionPageGuardTopologyV2WideWithCompactReceipts(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWideCompactReceiptStickyTopology)
}

// OpenStickyMotionPageGuardTopologyWideWithLosslessPages pins V3 page
// encoding with compact receipts in an isolated 512-ID guarded namespace.
func OpenStickyMotionPageGuardTopologyWideWithLosslessPages(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWideLosslessStickyTopology)
}

// OpenStickyMotionPageGuardTopologyWideWithRelativePages pins fixed-step
// replay and compact receipts in a fresh 512-ID guarded namespace.
func OpenStickyMotionPageGuardTopologyWideWithRelativePages(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(requested.MotionBarriers) != 0 {
		return nil, ErrPlacementMode
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageGuardWideRelativeStickyTopology)
}

// OpenStickyMotionPageTopologyWithStandbys pins compact storage, the fixed
// geometry and a leased same-Cell replacement cohort in a fresh namespace.
func OpenStickyMotionPageTopologyWithStandbys(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby,
) (*Store, error) {
	if len(standbys) == 0 {
		return nil, ErrConflict
	}
	return openStickyTopology(ctx, kv, namespace, requested, standbys, motionPageStickyTopology)
}

func openStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string,
	requested mesh.Topology, standbys []mesh.Standby, mode stickyTopologyMode,
) (*Store, error) {
	s, err := New(kv, namespace)
	if err != nil {
		return nil, err
	}
	s.stickyGeometry = mode == editableStickyTopology || mode == resizableStickyTopology || mode == balancedStickyTopology
	s.stickyResize = mode == resizableStickyTopology || mode == balancedStickyTopology
	s.stickyBalanceEnabled = mode == balancedStickyTopology
	relative := mode == motionPageGuardWideRelativeStickyTopology
	lossless := mode == motionPageGuardWideLosslessStickyTopology || relative
	s.compactVelocityReceipts = mode == motionPageGuardWideCompactReceiptStickyTopology || lossless
	s.stickyMotionRosterStamp = mode == motionPageGuardWideRosterStickyTopology || s.compactVelocityReceipts
	wide := mode == motionPageGuardWideStickyTopology || s.stickyMotionRosterStamp
	wireV2 := wide || mode == motionPageGuardWireV2StickyTopology
	guarded := wireV2 || mode == motionPageGuardStickyTopology
	s.stickyMotionPage = mode == motionPageStickyTopology || guarded
	var motionPages *motionPageStore
	if s.stickyMotionPage {
		motionPages, err = newMotionPageStore(kv, s.prefix)
		if err != nil {
			return nil, err
		}
		if relative {
			motionPages.enableRelativePages(s.prefix, requested.Bounds)
		} else if lossless {
			motionPages.enableLosslessPages(s.prefix)
		} else if wide {
			motionPages.enableWidePages(s.prefix)
		} else {
			motionPages.wireV2 = wireV2
			if guarded {
				motionPages.enableBaseGuards(s.prefix)
			}
		}
	}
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
		switch {
		case relative:
			policy.Mode = stickyMotionPageGuardWideRelativeStandbyMode
		case lossless:
			policy.Mode = stickyMotionPageGuardWideLosslessStandbyMode
		case s.compactVelocityReceipts:
			policy.Mode = stickyMotionPageGuardWideCompactReceiptStandbyMode
		case s.stickyMotionRosterStamp:
			policy.Mode = stickyMotionPageGuardWideRosterStandbyMode
		case wide:
			policy.Mode = stickyMotionPageGuardWideStandbyMode
		case mode == motionPageGuardWireV2StickyTopology:
			policy.Mode = stickyMotionPageGuardWireV2StandbyMode
		case s.stickyMotionPage:
			policy.Mode = stickyMotionPageStandbyMode
		case s.stickyBalanceEnabled:
			policy.Mode = stickyBalanceStandbyMode
		case s.stickyResize:
			policy.Mode = stickyResizeStandbyMode
		case s.stickyGeometry:
			policy.Mode = stickyGeometryStandbyMode
		}
		modeValue, err = policy.descriptor()
	case s.stickyBalanceEnabled:
		modeValue, err = stickyLayoutMarker(stickyBalanceMode, base)
	case s.stickyResize:
		modeValue, err = stickyLayoutMarker(stickyResizeMode, base)
	case s.stickyGeometry:
		modeValue, err = stickyLayoutMarker(stickyGeometryMode, base)
	case relative:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWideRelativeMode, base)
	case lossless:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWideLosslessMode, base)
	case s.compactVelocityReceipts:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWideCompactReceiptMode, base)
	case s.stickyMotionRosterStamp:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWideRosterMode, base)
	case wide:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWideMode, base)
	case mode == motionPageGuardWireV2StickyTopology:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardWireV2Mode, base)
	case guarded:
		modeValue, err = stickyLayoutMarker(stickyMotionPageGuardMode, base)
	case s.stickyMotionPage:
		modeValue, err = stickyLayoutMarker(stickyMotionPageMode, base)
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
				!s.matchesStickyLayout(live, mode.Revision, base) {
				return nil, ErrPlacementMode
			}
			pinned, err := newStore(kv, namespace, mode.Revision)
			if err != nil {
				return nil, err
			}
			pinned.stickyStandby, pinned.stickyGeometry = policy, s.stickyGeometry
			pinned.stickyResize, pinned.stickyBalanceEnabled = s.stickyResize, s.stickyBalanceEnabled
			pinned.stickyMotionRosterStamp = s.stickyMotionRosterStamp
			pinned.compactVelocityReceipts = s.compactVelocityReceipts
			if motionPages != nil {
				pinned.stickyMotionPage = true
				pinned.motionPages, pinned.kv = motionPages, motionPages
			}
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

const (
	stickyResizeMode                            = "sticky-resize-v1"
	stickyBalanceMode                           = "sticky-balance-v1"
	stickyMotionPageMode                        = "sticky-motion-page-v1"
	stickyMotionPageGuardMode                   = "sticky-motion-page-guards-v1"
	stickyMotionPageGuardWireV2Mode             = "sticky-motion-page-guards-wire-v2"
	stickyMotionPageGuardWideMode               = "sticky-motion-page-guards-wire-v2-512"
	stickyMotionPageGuardWideRosterMode         = "sticky-motion-page-guards-wire-v2-512-roster-v1"
	stickyMotionPageGuardWideCompactReceiptMode = "sticky-motion-page-guards-wire-v2-512-roster-velocity-receipts-v1"
	stickyMotionPageGuardWideLosslessMode       = "sticky-motion-page-guards-wire-v3-512-roster-velocity-receipts-v1"
	stickyMotionPageGuardWideRelativeMode       = "guarded-relative-v1"
)

func (s *Store) matchesStickyLayout(live topologySnapshot, modeRevision int64, base mesh.Topology) bool {
	policy := s.stickyStandby
	combined := s.hasStickyGeometryStandby()
	if !live.StickyOwnership || live.stickyGeometry != s.stickyGeometry || live.stickyGeometryStandby != combined ||
		live.stickyResize != s.stickyResize || live.stickyBalance != s.stickyBalanceEnabled ||
		live.stickyMotionPage != s.stickyMotionPage || live.revision < modeRevision {
		return false
	}
	if live.Version == 1 || (!s.stickyGeometry && policy == nil) {
		return live.revision == modeRevision && live.Version == 1 && live.Bounds == base.Bounds &&
			slices.Equal(live.Assignments, base.Assignments) && slices.Equal(live.MotionBarriers, base.MotionBarriers)
	}
	if live.revision <= modeRevision || (policy != nil && !policy.authorizes(live.Topology)) {
		return false
	}
	if !s.stickyGeometry {
		return true
	}
	_, err := live.Layout()
	return err == nil && live.Bounds == base.Bounds && slices.Equal(live.MotionBarriers, base.MotionBarriers) &&
		(s.stickyResize || combined || sameStickyOwners(live.Assignments, base.Assignments))
}
