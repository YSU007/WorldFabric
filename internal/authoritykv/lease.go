package authoritykv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"time"
)

var ErrLeaseExpired = errors.New("etcd membership lease expired")

const maxLeaseSeconds = math.MaxInt64 / int64(time.Second)

type Lease struct {
	ID         int64
	TTLSeconds int64
}

type leaseResponse struct {
	Header responseHeader `json:"header"`
	ID     int64          `json:"ID,string"`
	TTL    int64          `json:"TTL,string"`
	Error  string         `json:"error"`
}

// GrantLease creates an unattached server lease. A grant with an ambiguous
// result may expire on its own. No membership key is written by this call.
func (e *Etcd) GrantLease(ctx context.Context, ttl int64) (Lease, error) {
	if ttl <= 0 || ttl > maxLeaseSeconds {
		return Lease{}, ErrInvalid
	}
	request := struct {
		TTL int64 `json:"TTL,string"`
	}{ttl}
	payload, err := e.callLease(ctx, "/v3/lease/grant", request, readFullResponse, false)
	if err != nil {
		return Lease{}, err
	}
	var result leaseResponse
	if err := json.Unmarshal(payload, &result); err != nil || result.Header.Revision < 1 ||
		result.ID == 0 || result.TTL <= 0 || result.TTL > maxLeaseSeconds || result.Error != "" {
		return Lease{}, fmt.Errorf("%w: invalid etcd lease grant", ErrUnavailable)
	}
	return Lease{ID: result.ID, TTLSeconds: result.TTL}, nil
}

// KeepAlive renews an existing lease without writing a key or advancing its
// modification revision. Expired IDs must never be replaced by the caller.
func (e *Etcd) KeepAlive(ctx context.Context, id int64) error {
	if id == 0 {
		return ErrInvalid
	}
	request := struct {
		ID int64 `json:"ID,string"`
	}{id}
	raw, err := e.callLease(ctx, "/v3/lease/keepalive", request, readLeaseEvent, true)
	if err != nil {
		return err
	}
	var event struct {
		Result leaseResponse `json:"result"`
	}
	if err := json.Unmarshal(raw, &event); err != nil || event.Result.ID != id ||
		event.Result.Header.Revision < 1 || event.Result.Error != "" {
		return fmt.Errorf("%w: invalid etcd lease keepalive", ErrUnavailable)
	}
	if event.Result.TTL <= 0 {
		return ErrLeaseExpired
	}
	return nil
}

func (e *Etcd) callLease(ctx context.Context, path string, request any,
	read func(io.Reader) ([]byte, error), retry bool,
) ([]byte, error) {
	body, err := json.Marshal(request)
	if err != nil {
		return nil, err
	}
	start := e.next.Add(1) - 1
	preferred := -1
	if retry {
		preferred = e.preferredReadIndex()
	}
	deadline, bounded := ctx.Deadline()
	failures := []error{ErrUnavailable}
	for i := range e.endpoints {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		attempt := ctx
		var stopAttempt context.CancelFunc
		remaining := len(e.endpoints) - i
		if retry && bounded && remaining > 1 {
			available := time.Until(deadline)
			budget := available / time.Duration(remaining)
			if i == 0 && preferred >= 0 {
				// Give the observed leader time to renew under contention.
				// Retain one third for the other voters if the hint is stale.
				budget = available - available/3
			}
			attempt, stopAttempt = context.WithTimeout(ctx, budget)
		}
		raw, err := e.postReading(attempt, e.preferredEndpoint(start, i, preferred), path, body, read)
		if stopAttempt != nil {
			stopAttempt()
		}
		if err == nil {
			return raw, nil
		}
		if errors.Is(err, ErrRejected) {
			return nil, err
		}
		if !retry && !errors.Is(err, errUnreachable) {
			return nil, errors.Join(ErrResultUnknown, err)
		}
		failures = append(failures, err)
	}
	return nil, errors.Join(failures...)
}

func readLeaseEvent(body io.Reader) ([]byte, error) {
	// The gateway wraps each stream response in a separate JSON object. Read
	// one response and let postReading close the body instead of waiting EOF.
	var event json.RawMessage
	if err := json.NewDecoder(io.LimitReader(body, 8<<10)).Decode(&event); err != nil {
		return nil, err
	}
	return event, nil
}
