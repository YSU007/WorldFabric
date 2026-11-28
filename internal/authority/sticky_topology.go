package authority

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var ErrStickyFixedLayout = errors.New("durable sticky ownership requires a fixed topology")

const (
	stickyPlacementMode        = "sticky-v1"
	indexedStickyPlacementMode = "sticky-indexed-v1"
)

// OpenStickyTopology installs an immutable layout and write admission marker
// in a new namespace, or opens a writer for their existing paired revision.
func OpenStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, false)
}

// OpenIndexedStickyTopology opts a new namespace into the experimental
// canonical spatial membership contract. Existing placement modes cannot
// be converted by this opener.
func OpenIndexedStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology) (*Store, error) {
	return openStickyTopology(ctx, kv, namespace, requested, true)
}

func openStickyTopology(ctx context.Context, kv authoritykv.Store, namespace string, requested mesh.Topology, indexed bool) (*Store, error) {
	s, err := New(kv, namespace)
	if err != nil {
		return nil, err
	}
	requested.StickyOwnership = true
	base, err := initialTopology(requested)
	if err != nil {
		return nil, err
	}
	topologyWrite, err := s.topologyWrite(base)
	if err != nil {
		return nil, err
	}
	modeValue := []byte(stickyPlacementMode)
	if indexed {
		modeValue = []byte(indexedStickyPlacementMode)
		topologyWrite.Data, err = json.Marshal(indexedStickyTopologyRecord{Topology: topologyRecord{Topology: base}})
		if err != nil {
			return nil, err
		}
	}
	modeKey := s.placementModeKey()
	keys := []string{modeKey, s.topologyKey(), s.nextIDKey()}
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
			if mode.Revision == 0 || live.revision != mode.Revision || !bytes.Equal(mode.Data, modeValue) ||
				!live.StickyOwnership || live.spatialIndexed != indexed || live.Bounds != base.Bounds || !slices.Equal(live.Assignments, base.Assignments) ||
				!slices.Equal(live.MotionBarriers, base.MotionBarriers) {
				return nil, ErrPlacementMode
			}
			writer, err := newStore(kv, namespace, mode.Revision)
			if err == nil && indexed {
				writer.spatialLayout, err = base.Layout()
			}
			return writer, err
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
