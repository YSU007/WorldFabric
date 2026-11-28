package authority

import (
	"context"
	"encoding/json"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

// BalanceAuthority fences new automatic topology proposals to the exact
// role and member revisions observed before collecting load.
type BalanceAuthority struct {
	store  *Store
	role   authoritykv.Check
	member authoritykv.Check
}

func (s *Store) balanceRoleKey() string {
	return s.prefix + "balance-role"
}

// TryAcquireBalancer returns the calling member's current role, or nil if
// another eligible member holds it or has preference for a vacant role.
// The role shares the member's lease. A valid incumbent retains the role
// when a preferred member joins or returns.
func (s *Store) TryAcquireBalancer(ctx context.Context, actor mesh.Identity, preferred foundation.NodeID) (*BalanceAuthority, error) {
	if !validIdentity(actor) || !validName(string(preferred)) {
		return nil, ErrNoMember
	}
	data, err := json.Marshal(actor)
	if err != nil {
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		member, value, err := s.memberValue(ctx, actor.Node)
		if err != nil {
			return nil, err
		}
		if memberIdentity(member) != actor || value.LeaseID == 0 {
			return nil, ErrNoMember
		}
		role, _, err := s.kv.Get(ctx, s.balanceRoleKey())
		if err != nil {
			return nil, err
		}
		memberCheck := authoritykv.Check{Key: s.memberKey(actor.Node), Revision: value.Revision}
		roleCheck := authoritykv.Check{Key: s.balanceRoleKey(), Revision: role.Revision}
		checks := []authoritykv.Check{roleCheck, memberCheck}
		if role.Revision != 0 {
			var holder mesh.Identity
			if err := json.Unmarshal(role.Data, &holder); err != nil {
				return nil, err
			}
			if !validIdentity(holder) || role.LeaseID == 0 {
				return nil, ErrFenced
			}
			if holder == actor && role.LeaseID == value.LeaseID {
				return &BalanceAuthority{store: s, role: roleCheck, member: memberCheck}, nil
			}
			if holder.Node != actor.Node {
				incumbent, incumbentValue, err := s.memberValue(ctx, holder.Node)
				if err != nil {
					return nil, err
				}
				if memberIdentity(incumbent) == holder && incumbentValue.LeaseID == role.LeaseID {
					return nil, nil
				}
				checks = append(checks, authoritykv.Check{Key: s.memberKey(holder.Node), Revision: incumbentValue.Revision})
			}
		}
		if actor.Node != preferred {
			_, preferredValue, err := s.memberValue(ctx, preferred)
			if err != nil {
				return nil, err
			}
			if preferredValue.LeaseID != 0 {
				return nil, nil
			}
			checks = append(checks, authoritykv.Check{Key: s.memberKey(preferred), Revision: preferredValue.Revision})
		}
		// Re-read the stored role to obtain its revision. A failed comparison
		// may mean that a better candidate joined during this attempt.
		_, err = s.transact(ctx, checks, []authoritykv.Write{{Key: roleCheck.Key, Data: data, LeaseID: value.LeaseID}})
		if err != nil {
			return nil, err
		}
	}
}

// ApplyBalancedTopology requires the original role at the first durable write
// of a plan. An admitted staged plan and its receipt can outlive that role.
func (s *Store) ApplyBalancedTopology(ctx context.Context, token *BalanceAuthority, plan mesh.TopologyPlan) (mesh.Topology, error) {
	if token == nil || token.store != s {
		return mesh.Topology{}, ErrFenced
	}
	return s.applyTopologyPlan(ctx, plan, []authoritykv.Check{token.role, token.member})
}

// ApplyMeasuredTopology admits a new load-based proposal against the observed
// topology and the participating members. Mesh supplies both load reporters
// for a Merge, or the source reporter and selected standby for a Split.
// After staged admission recovery uses the persisted plan and geometry fences.
func (s *Store) ApplyMeasuredTopology(ctx context.Context, token *BalanceAuthority, plan mesh.TopologyPlan,
	topologyRevision int64, participants []mesh.Member,
) (mesh.Topology, error) {
	checks, err := s.measuredTopologyChecks(ctx, token, topologyRevision, participants)
	if err != nil {
		return mesh.Topology{}, err
	}
	return s.applyTopologyPlan(ctx, plan, checks)
}

func (s *Store) balanceRoleChecks(token *BalanceAuthority) ([]authoritykv.Check, error) {
	if token != nil {
		if token.store != s {
			return nil, ErrFenced
		}
		return []authoritykv.Check{token.role, token.member}, nil
	}
	return nil, nil
}

func (s *Store) measuredTopologyChecks(ctx context.Context, token *BalanceAuthority, topologyRevision int64, participants []mesh.Member) ([]authoritykv.Check, error) {
	if topologyRevision <= 0 || len(participants) < 1 || len(participants) > 2 {
		return nil, ErrFenced
	}
	role, err := s.balanceRoleChecks(token)
	if err != nil {
		return nil, err
	}
	checks := append([]authoritykv.Check{{Key: s.topologyKey(), Revision: topologyRevision}}, role...)
	for _, expected := range participants {
		observed, check, err := s.currentMember(ctx, memberIdentity(expected))
		if err != nil {
			return nil, asFenced(err)
		}
		if observed != expected {
			return nil, ErrFenced
		}
		checks = append(checks, check)
	}
	return checks, nil
}

// addTopologyAdmissionChecks shares guards already present in a topology
// transaction and detects a stale observation before a proposal can write.
func addTopologyAdmissionChecks(checks, admission []authoritykv.Check) ([]authoritykv.Check, error) {
	for _, expected := range admission {
		i := slices.IndexFunc(checks, func(check authoritykv.Check) bool { return check.Key == expected.Key })
		if i < 0 {
			checks = append(checks, expected)
		} else if checks[i] != expected {
			return nil, ErrFenced
		}
	}
	return checks, nil
}

func (s *Store) checkBalanceAdmission(ctx context.Context, admission []authoritykv.Check) error {
	for _, expected := range admission {
		observed, err := s.checkAt(ctx, expected.Key)
		if err != nil {
			return err
		}
		if expected != observed {
			return ErrFenced
		}
	}
	return nil
}
