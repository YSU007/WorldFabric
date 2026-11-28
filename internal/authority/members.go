package authority

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

type memberWorkMode uint8

const (
	scopedWorkMember memberWorkMode = iota
	legacyScanMember
	eventTimerWorkMember
	eventSettledWorkMember
	eventDeadlineWorkMember
)

// Attach installs a process incarnation. Once replaced or detached, the same
// incarnation can never become current again in this namespace.
func (s *Store) Attach(ctx context.Context, member mesh.Member) error {
	return s.attach(ctx, member, 0, scopedWorkMember)
}

// AttachLeased installs the member key on the etcd lease. A permanent
// incarnation marker in the same transaction forbids reuse after expiry.
func (s *Store) AttachLeased(ctx context.Context, member mesh.Member, leaseID int64) error {
	if leaseID == 0 {
		return authoritykv.ErrInvalid
	}
	return s.attach(ctx, member, leaseID, scopedWorkMember)
}

// AttachWithLegacyScan atomically admits a Worker only while the namespace
// allows its legacy scan configuration. A zero lease keeps the key permanent.
func (s *Store) AttachWithLegacyScan(ctx context.Context, member mesh.Member, leaseID int64) error {
	return s.attach(ctx, member, leaseID, legacyScanMember)
}

// AttachWithEventTimerWorkIndex admits a V3 worker under the schema CAS. A
// zero lease keeps the member key permanent.
func (s *Store) AttachWithEventTimerWorkIndex(ctx context.Context, member mesh.Member, leaseID int64) error {
	return s.attach(ctx, member, leaseID, eventTimerWorkMember)
}

// AttachWithEventSettledWorkIndex admits a V4 worker under the schema CAS.
// A zero lease keeps the member key permanent.
func (s *Store) AttachWithEventSettledWorkIndex(ctx context.Context, member mesh.Member, leaseID int64) error {
	return s.attach(ctx, member, leaseID, eventSettledWorkMember)
}

// AttachWithEventDeadlineWorkIndex admits a V5 worker under the schema CAS.
// A zero lease keeps the key permanent.
func (s *Store) AttachWithEventDeadlineWorkIndex(ctx context.Context, member mesh.Member, leaseID int64) error {
	return s.attach(ctx, member, leaseID, eventDeadlineWorkMember)
}

func (s *Store) attach(ctx context.Context, member mesh.Member, leaseID int64, work memberWorkMode) error {
	actor := memberIdentity(member)
	if !validMember(member) {
		return ErrNoMember
	}
	key, retired := s.memberKey(actor.Node), s.retiredKey(actor)
	data, err := json.Marshal(member)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		schema, phase, err := s.workSchema(ctx)
		if err != nil {
			return err
		}
		if rebuildingWorkSchema(phase) {
			return ErrWorkIndexUpgrade
		}
		if work == eventDeadlineWorkMember && phase != workSchemaV5 {
			return ErrEventDeadlineIndexNotReady
		}
		if work != eventDeadlineWorkMember && phase == workSchemaV5 {
			return ErrEventDeadlineIndexRequired
		}
		if work == eventSettledWorkMember && phase != workSchemaV4 {
			return ErrEventSettledIndexNotReady
		}
		if work != eventSettledWorkMember && phase == workSchemaV4 {
			return ErrEventSettledIndexRequired
		}
		if work == eventTimerWorkMember && phase != workSchemaV3 {
			return ErrEventTimerIndexNotReady
		}
		if work != eventTimerWorkMember && phase == workSchemaV3 {
			return ErrEventTimerIndexRequired
		}
		if work == legacyScanMember && phase != 0 {
			return ErrWorkIndexRequired
		}
		fence, err := s.checkAt(ctx, s.standbyFenceKey(actor.Node))
		if err != nil {
			return err
		}
		if fence.Revision != 0 {
			return ErrFenced
		}
		admission, admissionRevision, err := s.readNodeAdmission(ctx, s.kv.Get, actor.Node)
		if err != nil {
			return err
		}
		if admissionRevision != 0 && (admission.Retired || admission.Cell != member.Cell) {
			return ErrFenced
		}
		old, value, err := s.memberValue(ctx, actor.Node)
		if err != nil {
			return err
		}
		if old == member {
			if value.LeaseID != leaseID {
				return ErrFenced
			}
			if err := s.checkPlacementMode(ctx); err != nil {
				return err
			}
			s.rememberEventWriterSchema(schema, phase)
			return nil
		}
		if value.Revision != 0 && (old.Cell != member.Cell || old.Incarnation == member.Incarnation) {
			return ErrConflict
		}
		if _, found, err := s.kv.Get(ctx, retired); err != nil {
			return err
		} else if found {
			return ErrFenced
		}
		checks := []authoritykv.Check{{Key: key, Revision: value.Revision}, {Key: retired}, schema, fence,
			{Key: s.nodeAdmissionKey(actor.Node), Revision: admissionRevision}}
		writes := []authoritykv.Write{{Key: key, Data: data, LeaseID: leaseID}}
		if leaseID != 0 {
			writes = append(writes, authoritykv.Write{Key: retired, Data: []byte{1}},
				authoritykv.Write{Key: s.leasedMemberKey(actor.Node), Data: []byte(actor.Incarnation)})
		}
		if value.Revision != 0 {
			writes = append(writes, authoritykv.Write{Key: s.retiredKey(memberIdentity(old)), Data: []byte{1}})
		}
		ok, err := s.transact(ctx, checks, writes)
		if ok && err == nil {
			s.rememberEventWriterSchema(schema, phase)
		}
		if err != nil || ok {
			return err
		}
	}
}

func (s *Store) Detach(ctx context.Context, actor mesh.Identity) error {
	if !validIdentity(actor) {
		return ErrNoMember
	}
	key := s.memberKey(actor.Node)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		current, rev, err := s.memberAt(ctx, actor.Node)
		if err != nil {
			return err
		}
		if rev == 0 || memberIdentity(current) != actor {
			return nil
		}
		ok, err := s.transact(ctx, []authoritykv.Check{{Key: key, Revision: rev}}, []authoritykv.Write{
			{Key: key, Delete: true}, {Key: s.retiredKey(actor), Data: []byte{1}},
		})
		if err != nil || ok {
			return err
		}
	}
}

func (s *Store) Members(ctx context.Context) ([]mesh.Member, error) {
	values, err := s.kv.List(ctx, s.prefix+"members/")
	if err != nil {
		return nil, err
	}
	members := make([]mesh.Member, 0, len(values))
	for _, value := range values {
		member, err := decodeMember(value)
		if err != nil {
			return nil, err
		}
		if value.Key != s.memberKey(member.Node) {
			return nil, fmt.Errorf("member key %q does not match member %q", value.Key, member.Node)
		}
		members = append(members, member)
	}
	slices.SortFunc(members, func(a, b mesh.Member) int { return cmp.Compare(a.Node, b.Node) })
	return members, nil
}

// CheckMember performs a linearizable check of the active incarnation.
func (s *Store) CheckMember(ctx context.Context, actor mesh.Identity) error {
	_, _, err := s.currentMember(ctx, actor)
	return err
}

// Member reads one current member with a linearizable lookup.
func (s *Store) Member(ctx context.Context, node foundation.NodeID) (mesh.Member, error) {
	if !validName(string(node)) {
		return mesh.Member{}, ErrNoMember
	}
	member, revision, err := s.memberAt(ctx, node)
	if err == nil && revision == 0 {
		err = ErrNoMember
	}
	return member, err
}

func (s *Store) currentMember(ctx context.Context, actor mesh.Identity) (mesh.Member, authoritykv.Check, error) {
	return s.readCurrentMember(ctx, s.kv.Get, actor)
}

func (s *Store) readCurrentMember(ctx context.Context, get readKey, actor mesh.Identity) (mesh.Member, authoritykv.Check, error) {
	if !validIdentity(actor) {
		return mesh.Member{}, authoritykv.Check{}, ErrNoMember
	}
	member, value, err := s.readMemberValue(ctx, get, actor.Node)
	if err != nil {
		return mesh.Member{}, authoritykv.Check{}, err
	}
	if value.Revision == 0 || memberIdentity(member) != actor {
		return mesh.Member{}, authoritykv.Check{}, ErrNoMember
	}
	return member, authoritykv.Check{Key: s.memberKey(actor.Node), Revision: value.Revision}, nil
}

func (s *Store) memberAt(ctx context.Context, node foundation.NodeID) (mesh.Member, int64, error) {
	member, value, err := s.memberValue(ctx, node)
	return member, value.Revision, err
}

func (s *Store) memberValue(ctx context.Context, node foundation.NodeID) (mesh.Member, authoritykv.Value, error) {
	return s.readMemberValue(ctx, s.kv.Get, node)
}

func (s *Store) readMemberValue(ctx context.Context, get readKey, node foundation.NodeID) (mesh.Member, authoritykv.Value, error) {
	value, found, err := get(ctx, s.memberKey(node))
	if err != nil || !found {
		return mesh.Member{}, authoritykv.Value{}, err
	}
	member, err := decodeMember(value)
	if err == nil && member.Node != node {
		err = fmt.Errorf("member key does not match member %q", member.Node)
	}
	return member, value, err
}

func decodeMember(value authoritykv.Value) (mesh.Member, error) {
	var member mesh.Member
	if err := json.Unmarshal(value.Data, &member); err != nil {
		return mesh.Member{}, err
	}
	if !validMember(member) || value.Revision <= 0 {
		return mesh.Member{}, ErrNoMember
	}
	return member, nil
}

func validMember(member mesh.Member) bool {
	return validIdentity(memberIdentity(member)) && validName(string(member.Cell)) && mesh.ValidEndpoint(member.Endpoint)
}

func (s *Store) memberKey(node foundation.NodeID) string {
	return s.prefix + "members/" + part(string(node))
}

func (s *Store) retiredKey(actor mesh.Identity) string {
	return s.prefix + "retired/" + part(string(actor.Node)) + "/" + part(actor.Incarnation)
}

func (s *Store) leasedMemberKey(node foundation.NodeID) string {
	return s.prefix + "leased-members/" + part(string(node))
}
