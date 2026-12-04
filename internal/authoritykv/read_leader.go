package authoritykv

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

const (
	readLeaderStatusPath = "/v3/maintenance/status"
	readLeaderPoll       = 2 * time.Second
	readLeaderTTL        = 4 * time.Second
	readLeaderTimeout    = 300 * time.Millisecond
	readLeaderMaxStatus  = 8 << 10
)

type leaderReadPreference struct {
	preferWrites bool
	now          func() time.Time
	hint         atomic.Pointer[readLeaderHint]
}

type readLeaderHint struct {
	index   int
	expires time.Time
}

// RunLeaderReadPreference optionally favors a recently observed leader for
// reads and lease renewals from three distinct configured voting endpoints.
// Call it in a caller-owned goroutine and cancel ctx to clear the hint.
func (e *Etcd) RunLeaderReadPreference(ctx context.Context) error {
	return e.runLeaderReadPreference(ctx, false)
}

// RunLeaderReadWritePreference also tries the verified leader first for KV
// write transactions. It does not change quorum or retry semantics.
func (e *Etcd) RunLeaderReadWritePreference(ctx context.Context) error {
	return e.runLeaderReadPreference(ctx, true)
}

func (e *Etcd) runLeaderReadPreference(ctx context.Context, preferWrites bool) error {
	if err := e.ValidateLeaderReadPreference(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p := &leaderReadPreference{preferWrites: preferWrites, now: time.Now}
	if !e.readLeader.CompareAndSwap(nil, p) {
		return fmt.Errorf("%w: leader read preference is already running", ErrInvalid)
	}
	defer e.readLeader.Store(nil)
	ticker := time.NewTicker(readLeaderPoll)
	defer ticker.Stop()
	for ctx.Err() == nil {
		p.refresh(ctx, e)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return ctx.Err()
}

// ValidateLeaderReadPreference checks the effective endpoints after URL
// normalization and duplicate removal.
func (e *Etcd) ValidateLeaderReadPreference() error {
	if len(e.endpoints) != 3 {
		return fmt.Errorf("%w: leader read preference requires exactly three distinct etcd voter endpoints", ErrInvalid)
	}
	return nil
}

// LeaderReadHintActive reports the availability of a current routing hint.
func (e *Etcd) LeaderReadHintActive() bool {
	return e.preferredReadIndex() >= 0
}

// LeaderWriteHintActive reports whether writes currently try the leader first.
func (e *Etcd) LeaderWriteHintActive() bool {
	return e.preferredWriteIndex() >= 0
}

// LeaderPreferredWriteAcks counts successful write transactions acknowledged
// by the endpoint selected on the first attempt using the leader hint.
func (e *Etcd) LeaderPreferredWriteAcks() uint64 {
	return e.leaderPreferredWriteAcks.Load()
}

func (p *leaderReadPreference) refresh(ctx context.Context, e *Etcd) {
	started := p.now()
	probe, cancel := context.WithTimeout(ctx, readLeaderTimeout)
	defer cancel()
	var votes [3]readLeaderStatus
	var pending sync.WaitGroup
	pending.Add(len(votes))
	for i, endpoint := range e.endpoints {
		go func() {
			defer pending.Done()
			raw, err := e.postReading(probe, endpoint, readLeaderStatusPath, []byte("{}"), readLeaderStatusBody)
			if err == nil {
				var status readLeaderStatus
				if json.Unmarshal(raw, &status) == nil {
					votes[i] = status
				}
			}
		}()
	}
	pending.Wait()
	index := chooseReadLeader(votes)
	if index < 0 || ctx.Err() != nil {
		p.hint.Store(nil)
		return
	}
	p.hint.Store(&readLeaderHint{index: index, expires: started.Add(readLeaderTTL)})
}

func readLeaderStatusBody(body io.Reader) ([]byte, error) {
	raw, err := io.ReadAll(io.LimitReader(body, readLeaderMaxStatus+1))
	if len(raw) > readLeaderMaxStatus {
		return nil, errResponseLimit
	}
	return raw, err
}

func (e *Etcd) preferredReadIndex() int {
	return e.readLeader.Load().currentIndex()
}

func (e *Etcd) preferredWriteIndex() int {
	if p := e.readLeader.Load(); p != nil && p.preferWrites {
		return p.currentIndex()
	}
	return -1
}

func (p *leaderReadPreference) currentIndex() int {
	if p != nil {
		if hint := p.hint.Load(); hint != nil && p.now().Before(hint.expires) {
			return hint.index
		}
	}
	return -1
}

// preferredEndpoint puts the hint first and preserves the order of the
// remaining round-robin attempts. Each endpoint is attempted at most once.
func (e *Etcd) preferredEndpoint(start uint64, attempt, preferred int) string {
	if preferred < 0 {
		return e.endpoint(start, attempt)
	}
	if attempt == 0 {
		return e.endpoints[preferred]
	}
	size := len(e.endpoints)
	initial := int(start % uint64(size))
	preferredOffset := (preferred + size - initial) % size
	offset := attempt - 1
	if offset >= preferredOffset {
		offset++
	}
	return e.endpoint(start, offset)
}

type readLeaderID uint64

// The etcd JSON gateway quotes uint64 fields. Read both JSON forms without
// converting member identities through floating point.
func (id *readLeaderID) UnmarshalJSON(raw []byte) error {
	parsed, err := strconv.ParseUint(string(bytes.Trim(raw, `"`)), 10, 64)
	if err == nil {
		*id = readLeaderID(parsed)
	}
	return err
}

type readLeaderStatus struct {
	Header struct {
		Cluster readLeaderID `json:"cluster_id"`
		Member  readLeaderID `json:"member_id"`
		Term    readLeaderID `json:"raft_term"`
	} `json:"header"`
	Version      string       `json:"version"`
	Errors       []string     `json:"errors"`
	Leader       readLeaderID `json:"leader"`
	Learner      bool         `json:"isLearner"`
	LearnerSnake bool         `json:"is_learner"`
}

func (s readLeaderStatus) voter() bool {
	return s.Header.Cluster != 0 && s.Header.Member != 0 && !s.Learner && !s.LearnerSnake
}

func chooseReadLeader(statuses [3]readLeaderStatus) int {
	var cluster, latestTerm readLeaderID
	for i, status := range statuses {
		if status.Learner || status.LearnerSnake {
			return -1
		}
		if !status.voter() {
			continue
		}
		if cluster != 0 && status.Header.Cluster != cluster {
			return -1
		}
		cluster = status.Header.Cluster
		latestTerm = max(latestTerm, status.Header.Term)
		for _, previous := range statuses[:i] {
			if previous.voter() && previous.Header.Member == status.Header.Member {
				return -1
			}
		}
	}
	for i, candidate := range statuses {
		if !candidate.voter() || candidate.Header.Term == 0 || candidate.Header.Term != latestTerm ||
			candidate.Leader != candidate.Header.Member {
			continue
		}
		for j, status := range statuses {
			if j != i && status.voter() && status.Leader == candidate.Leader && status.Header.Term == candidate.Header.Term {
				return i
			}
		}
	}
	return -1
}
