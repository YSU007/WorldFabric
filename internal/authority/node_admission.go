package authority

import (
	"context"
	"encoding/json"
	"errors"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

var ErrNodeAdmission = errors.New("invalid node admission")

// Existing Attach implementations refuse all standby fences. A standby plan
// cannot use this value as its ChangeID because valid names require UTF-8.
const retiredNodeFence = "\xff"

func (s *Store) nodeAdmissionKey(node foundation.NodeID) string {
	return s.prefix + "node-admissions/" + part(string(node))
}

func validNodeAdmission(request mesh.NodeAddRequest) bool {
	return validName(string(request.Node)) && validName(string(request.Cell)) &&
		(request.Zone == "" || validName(request.Zone))
}

// NodeAdmission reads an immutable placement reservation, including retirement.
func (s *Store) NodeAdmission(ctx context.Context, node foundation.NodeID) (mesh.NodeAdmission, error) {
	if !validName(string(node)) {
		return mesh.NodeAdmission{}, ErrNodeAdmission
	}
	admission, revision, err := s.readNodeAdmission(ctx, s.kv.Get, node)
	if err == nil && revision == 0 {
		err = ErrNotFound
	}
	return admission, err
}

func (s *Store) readNodeAdmission(ctx context.Context, get readKey, node foundation.NodeID) (mesh.NodeAdmission, int64, error) {
	value, found, err := get(ctx, s.nodeAdmissionKey(node))
	if err != nil || !found {
		return mesh.NodeAdmission{}, 0, err
	}
	var admission mesh.NodeAdmission
	if value.Revision <= 0 || json.Unmarshal(value.Data, &admission) != nil ||
		admission.Node != node || !validNodeAdmission(admission.NodeAddRequest) {
		return mesh.NodeAdmission{}, 0, ErrNodeAdmission
	}
	return admission, value.Revision, nil
}

// AddNode reserves a fresh dynamic placement. A repeat of the same reservation
// returns the stored record. A different reservation cannot reuse its NodeID.
func (s *Store) AddNode(ctx context.Context, request mesh.NodeAddRequest) (mesh.NodeAdmission, error) {
	if !validNodeAdmission(request) {
		return mesh.NodeAdmission{}, ErrNodeAdmission
	}
	return s.updateNodeAdmission(ctx, mesh.NodeAdmission{NodeAddRequest: request})
}

// RetireNode permanently closes a dynamic admission. The worker must first
// be absent from the active layout and detached from membership.
func (s *Store) RetireNode(ctx context.Context, node foundation.NodeID) (mesh.NodeAdmission, error) {
	if !validName(string(node)) {
		return mesh.NodeAdmission{}, ErrNodeAdmission
	}
	return s.updateNodeAdmission(ctx, mesh.NodeAdmission{NodeAddRequest: mesh.NodeAddRequest{Node: node}, Retired: true})
}

// RetireConfiguredNode may also create a retirement record for a static
// NodeID. The caller obtains its placement from trusted Worker configuration.
func (s *Store) RetireConfiguredNode(ctx context.Context, placement mesh.NodeAddRequest) (mesh.NodeAdmission, error) {
	if !validNodeAdmission(placement) {
		return mesh.NodeAdmission{}, ErrNodeAdmission
	}
	return s.updateNodeAdmission(ctx, mesh.NodeAdmission{NodeAddRequest: placement, Retired: true})
}

func (s *Store) updateNodeAdmission(ctx context.Context, requested mesh.NodeAdmission) (mesh.NodeAdmission, error) {
	node := requested.Node
	key, fence := s.nodeAdmissionKey(node), s.standbyFenceKey(node)
	absent := []string{s.memberKey(node), fence}
	if requested.Retired {
		absent = append(absent, s.geometryKey(), s.standbyRecoveryKey())
	} else {
		absent = append(absent, s.leasedMemberKey(node))
	}
	keys := append([]string{key, s.topologyKey()}, absent...)
	for {
		if err := ctx.Err(); err != nil {
			return mesh.NodeAdmission{}, err
		}
		reads := exactRead{kv: s.kv}
		if err := reads.load(ctx, keys...); err != nil {
			return mesh.NodeAdmission{}, err
		}
		prior, revision, err := s.readNodeAdmission(ctx, reads.get, node)
		if err != nil {
			return mesh.NodeAdmission{}, err
		}
		next := requested
		if requested.Retired {
			switch {
			case prior.Retired:
				return prior, nil
			case revision != 0:
				next.NodeAddRequest = prior.NodeAddRequest
			case requested.Cell == "":
				return mesh.NodeAdmission{}, ErrNotFound
			}
		} else if revision != 0 {
			if prior.Retired {
				return mesh.NodeAdmission{}, ErrFenced
			}
			if prior != requested {
				return mesh.NodeAdmission{}, ErrConflict
			}
			return prior, nil
		}

		top, err := s.readTopology(ctx, reads.get)
		if err != nil {
			return mesh.NodeAdmission{}, err
		}
		if top.StickyOwnership && (!top.stickyResize || !s.stickyResize) {
			return mesh.NodeAdmission{}, ErrStickyFixedLayout
		}
		if top.revision == 0 {
			return mesh.NodeAdmission{}, ErrNotFound
		}
		for _, assignment := range top.Assignments {
			if assignment.Node == node {
				return mesh.NodeAdmission{}, ErrConflict
			}
		}
		if requested.Retired && top.admission != nil {
			return mesh.NodeAdmission{}, ErrConflict
		}
		checks := []authoritykv.Check{{Key: key, Revision: revision}, s.topologyCheck(top)}
		for _, guard := range absent {
			if _, found, err := reads.get(ctx, guard); err != nil {
				return mesh.NodeAdmission{}, err
			} else if found {
				return mesh.NodeAdmission{}, ErrConflict
			}
			checks = append(checks, authoritykv.Check{Key: guard})
		}
		data, err := json.Marshal(next)
		if err != nil {
			return mesh.NodeAdmission{}, err
		}
		writes := []authoritykv.Write{{Key: key, Data: data}}
		if requested.Retired {
			writes = append(writes, authoritykv.Write{Key: fence, Data: []byte(retiredNodeFence)})
		}
		ok, err := s.transact(ctx, checks, writes)
		if errors.Is(err, authoritykv.ErrResultUnknown) {
			observed, readErr := s.NodeAdmission(ctx, node)
			if readErr == nil && observed == next {
				return observed, nil
			}
			return mesh.NodeAdmission{}, errors.Join(err, readErr)
		}
		if err != nil {
			return mesh.NodeAdmission{}, err
		}
		if ok {
			return next, nil
		}
	}
}
