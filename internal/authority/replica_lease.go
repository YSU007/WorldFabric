package authority

import (
	"context"
	"fmt"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// ReplicaLeaseState reads both member identities and the topology from a
// single linearizable snapshot. A supplier must not combine independent
// reads to decide whether to publish or renew a projection lease.
func (s *Store) ReplicaLeaseState(ctx context.Context, requester, supplier mesh.Identity) (TopologyState, mesh.Member, mesh.Member, error) {
	if !validIdentity(requester) || !validIdentity(supplier) || requester.Node == supplier.Node {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, ErrNoMember
	}
	backend, ok := s.kv.(authoritykv.ScopedStore)
	if !ok {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, authoritykv.ErrUnavailable
	}
	keys := []string{s.topologyKey(), s.memberKey(requester.Node), s.memberKey(supplier.Node)}
	values, err := backend.GetMany(ctx, keys)
	if err != nil {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, err
	}
	if len(values) != len(keys) {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, ErrNoMember
	}
	rows := make(map[string]authoritykv.Value, len(keys))
	for i, value := range values {
		if value.Key != keys[i] || value.Revision <= 0 {
			return TopologyState{}, mesh.Member{}, mesh.Member{}, fmt.Errorf("%w: invalid replica lease snapshot", authoritykv.ErrRejected)
		}
		rows[value.Key] = value
	}
	get := func(_ context.Context, key string) (authoritykv.Value, bool, error) {
		value, found := rows[key]
		return value, found, nil
	}
	top, err := s.readTopology(ctx, get)
	if err != nil {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, err
	}
	from, _, err := s.readCurrentMember(ctx, get, requester)
	if err != nil {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, err
	}
	to, _, err := s.readCurrentMember(ctx, get, supplier)
	if err != nil {
		return TopologyState{}, mesh.Member{}, mesh.Member{}, err
	}
	return top.state(), from, to, nil
}
