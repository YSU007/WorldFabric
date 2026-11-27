package meshnode

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"distributed_world_engine/protocol/mesh"
)

const (
	supplierLeaseTTL   = 15 * time.Second
	supplierLeaseLimit = 1024
)

var (
	errSupplierLeaseStale = errors.New("replica lease no longer matches")
	errSupplierLeaseLimit = errors.New("replica lease capacity exhausted")
)

type supplierLeaseKey struct {
	requester mesh.Identity
	id        string
}

// supplierLeaseTable retains only identity and shape evidence. Replica history
// and frame data remain in the cell's existing shared feed.
type supplierLeaseTable struct {
	mu         sync.Mutex
	now        func() time.Time
	limit      int
	closed     bool
	nextExpiry time.Time
	entries    map[supplierLeaseKey]*supplierLease
}

type supplierLease struct {
	scope   mesh.ReplicaLeaseScope
	shape   [sha256.Size]byte
	expires time.Time
	live    bool
	pending *supplierLeaseAttempt
	closed  bool
}

type supplierLeaseAttempt struct {
	scope mesh.ReplicaLeaseScope
	lease *supplierLease
}

func newSupplierLeaseTable(limit int) *supplierLeaseTable {
	return &supplierLeaseTable{now: time.Now, limit: limit, entries: make(map[supplierLeaseKey]*supplierLease)}
}

func leaseKey(scope mesh.ReplicaLeaseScope) supplierLeaseKey {
	return supplierLeaseKey{requester: scope.Requester, id: scope.LeaseID}
}

func leaseBinding(scope mesh.ReplicaLeaseScope) mesh.ReplicaLeaseScope {
	scope.ValidUntilUnixMS = 0
	return scope
}

func replicaLeaseShape(request mesh.ReplicaRequest) ([sha256.Size]byte, error) {
	request.After, request.Generation, request.TopologyVersion = 0, "", 0
	// Match on every field that selects data. Canonical struct encoding
	// also makes a nil optional selector equal to its omitted wire form.
	encoded, err := json.Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(encoded), nil
}

func validLeaseTime(scope mesh.ReplicaLeaseScope, now time.Time) bool {
	deadline := time.UnixMilli(scope.ValidUntilUnixMS)
	return deadline.After(now) && !deadline.After(now.Add(supplierLeaseTTL))
}

func (t *supplierLeaseTable) begin(scope mesh.ReplicaLeaseScope, shape [sha256.Size]byte) (*supplierLeaseAttempt, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if t.closed || !validLeaseTime(scope, now) {
		return nil, errSupplierLeaseStale
	}
	t.expireIfDue(now)
	key := leaseKey(scope)
	lease := t.entries[key]
	if lease != nil {
		if lease.scope != leaseBinding(scope) || lease.closed || lease.shape != shape {
			return nil, errSupplierLeaseStale
		}
		if lease.pending != nil {
			return nil, errSupplierLeaseLimit
		}
	} else {
		if len(t.entries) >= t.limit {
			return nil, errSupplierLeaseLimit
		}
		lease = &supplierLease{scope: leaseBinding(scope), shape: shape, expires: now.Add(supplierLeaseTTL)}
		t.entries[key] = lease
		t.rememberExpiry(lease.expires)
	}
	attempt := &supplierLeaseAttempt{scope: scope, lease: lease}
	lease.pending = attempt
	return attempt, nil
}

func (t *supplierLeaseTable) publish(ctx context.Context, attempt *supplierLeaseAttempt, current func() bool) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	lease, scope := attempt.lease, attempt.scope
	if !validLeaseTime(scope, now) || !now.Before(lease.expires) ||
		lease.pending != attempt || t.entries[leaseKey(scope)] != lease || !current() {
		return errSupplierLeaseStale
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	lease.pending, lease.live = nil, true
	lease.expires = now.Add(supplierLeaseTTL)
	return nil
}

func (t *supplierLeaseTable) abort(attempt *supplierLeaseAttempt) {
	t.mu.Lock()
	defer t.mu.Unlock()
	lease := attempt.lease
	key := leaseKey(lease.scope)
	if t.entries[key] != lease || lease.pending != attempt {
		return
	}
	lease.pending = nil
	if !lease.live && !lease.closed {
		delete(t.entries, key)
	}
}

func (t *supplierLeaseTable) release(scope mesh.ReplicaLeaseScope) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	if t.closed || !validLeaseTime(scope, now) {
		return errSupplierLeaseStale
	}
	t.expireIfDue(now)
	key := leaseKey(scope)
	lease := t.entries[key]
	if lease == nil {
		if len(t.entries) >= t.limit {
			return errSupplierLeaseLimit
		}
		lease = &supplierLease{scope: leaseBinding(scope)}
		t.entries[key] = lease
	} else if lease.scope != leaseBinding(scope) {
		return errSupplierLeaseStale
	} else if lease.closed {
		return nil
	}
	t.closeLease(lease, now)
	return nil
}

// revoke invalidates known matching state without creating a new tombstone
// for an unadmitted request.
func (t *supplierLeaseTable) revoke(scope mesh.ReplicaLeaseScope) {
	t.mu.Lock()
	defer t.mu.Unlock()
	lease := t.entries[leaseKey(scope)]
	if lease != nil && lease.scope == leaseBinding(scope) && !lease.closed {
		t.closeLease(lease, t.now())
	}
}

func (t *supplierLeaseTable) closeLease(lease *supplierLease, now time.Time) {
	lease.pending, lease.live, lease.closed = nil, false, true
	lease.expires = now.Add(supplierLeaseTTL)
	t.rememberExpiry(lease.expires)
}

func (t *supplierLeaseTable) expireIfDue(now time.Time) {
	if t.nextExpiry.IsZero() || now.Before(t.nextExpiry) {
		return
	}
	t.nextExpiry = time.Time{}
	for key, lease := range t.entries {
		if !now.Before(lease.expires) {
			delete(t.entries, key)
		} else {
			t.rememberExpiry(lease.expires)
		}
	}
}

func (t *supplierLeaseTable) rememberExpiry(expires time.Time) {
	if t.nextExpiry.IsZero() || expires.Before(t.nextExpiry) {
		t.nextExpiry = expires
	}
}

func (t *supplierLeaseTable) sweep(top *meshTopology) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	t.expireIfDue(now)
	if top == nil {
		return
	}
	for _, lease := range t.entries {
		// A newer local topology can supersede an earlier scope. An
		// earlier topology snapshot cannot revoke a newer lease.
		if !lease.closed && (lease.scope.TopologyRevision < top.revision || lease.scope.TopologyVersion < top.value.Version) {
			t.closeLease(lease, now)
		}
	}
}

func (t *supplierLeaseTable) liveCount(top *meshTopology) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := t.now()
	total := 0
	for _, lease := range t.entries {
		if lease.live && now.Before(lease.expires) &&
			(top == nil || (lease.scope.TopologyRevision == top.revision && lease.scope.TopologyVersion == top.value.Version)) {
			total++
		}
	}
	return total
}

func (t *supplierLeaseTable) close() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.closed = true
	clear(t.entries)
}
