package authoritykv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// PrefixWatchPosition identifies one revision in a cluster. Positions supplied
// by the caller must come from linearizable reads in that cluster.
type PrefixWatchPosition struct {
	ClusterID uint64
	Revision  int64
}

type PrefixWatchEvent struct {
	Value   Value // Revision is the commit revision, including for deletions.
	Deleted bool
}

// PrefixWatch reads an ordered prefix history from a complete caller snapshot.
// Calls to Through must be serialized and their requested revisions cannot
// decrease. Success returns only the new events through the requested
// revision. Future events remain buffered. An error is terminal and yields no
// events. Close is idempotent, can interrupt Through, and joins stream I/O.
type PrefixWatch interface {
	Through(context.Context, PrefixWatchPosition) ([]PrefixWatchEvent, error)
	Close() error
}

// PrefixWatcher is optional. The opening context owns the stream lifetime.
// The baseline at after must already be complete. The first call to Through
// verifies the remote watch and its progress; opening alone proves no history.
// The server may postpone progress until it reaches after.Revision+1. A new
// linearizable proof at the same position can use the complete caller baseline.
type PrefixWatcher interface {
	OpenPrefixWatch(ctx context.Context, prefix string, after PrefixWatchPosition) (PrefixWatch, error)
}

// ErrWatchClusterMismatch reports a well-formed response from a different
// cluster. Timeout and malformed responses cannot establish that fact.
var ErrWatchClusterMismatch = fmt.Errorf("%w: prefix watch cluster mismatch", ErrUnavailable)

var _ PrefixWatcher = (*Etcd)(nil)

const (
	prefixWatchPath       = "/v3/watch"
	prefixWatchID         = 1
	prefixWatchProgressID = -1 // The gateway's explicit stream-wide notification.
	maxWatchFrameBytes    = 256 << 10
	maxWatchPendingEvents = 512
	maxWatchPendingBytes  = 1 << 20
	watchProgressRetry    = 10 * time.Millisecond
	maxWatchProofWait     = 2 * time.Second
)

type watchCreateRequest struct {
	Key           []byte `json:"key"`
	End           []byte `json:"range_end"`
	StartRevision int64  `json:"start_revision,string"`
	ID            int64  `json:"watch_id,string"`
}

type wireWatchFrame struct {
	Header struct {
		responseHeader
		ClusterID json.Number `json:"cluster_id"`
	} `json:"header"`
	ID              int64 `json:"watch_id,string"`
	Created         bool  `json:"created"`
	Canceled        bool  `json:"canceled"`
	CompactRevision int64 `json:"compact_revision,string"`
	Fragment        bool  `json:"fragment"`
	Events          []struct {
		Type string    `json:"type"`
		KV   wireValue `json:"kv"`
	} `json:"events"`
}

type watchReadError struct{ err error }

type etcdPrefixWatch struct {
	ctx       context.Context
	cancel    context.CancelFunc
	read      *io.PipeReader
	write     *io.PipeWriter
	io        sync.WaitGroup
	frames    chan *wireWatchFrame
	notify    chan struct{}
	readError atomic.Pointer[watchReadError]

	prefix       string
	clusterID    uint64
	created      bool
	through      int64
	lastEvent    int64
	progress     int64
	pending      []PrefixWatchEvent
	pendingBytes int
}

func (e *Etcd) OpenPrefixWatch(ctx context.Context, prefix string, after PrefixWatchPosition) (PrefixWatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if prefix == "" || len(prefix) > maxProvenReadKeyBytes || after.ClusterID == 0 ||
		after.Revision <= 0 || after.Revision == math.MaxInt64 {
		return nil, fmt.Errorf("%w: invalid prefix watch baseline", ErrInvalid)
	}

	lifetime, cancel := context.WithCancel(ctx)
	reader, writer := io.Pipe()
	start := e.watchNext.Add(1) - 1
	req, err := http.NewRequestWithContext(lifetime, http.MethodPost, e.endpoint(start, 0)+prefixWatchPath, reader)
	if err != nil {
		cancel()
		_ = reader.Close()
		_ = writer.Close()
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	// With HTTP/1.1 keepalive, the Go server can wait for the remaining
	// request body before flushing Created. This dedicated connection need
	// not be reused. Proxies still have to preserve streaming in both directions.
	req.Close = true
	client := *e.client
	client.Timeout = 0 // The stream lifetime and bounded Through own deadlines.
	watch := &etcdPrefixWatch{
		ctx: lifetime, cancel: cancel, read: reader, write: writer,
		frames: make(chan *wireWatchFrame), notify: make(chan struct{}, 1),
		prefix: prefix, clusterID: after.ClusterID, through: after.Revision, lastEvent: after.Revision,
	}
	watch.io.Add(2)
	go watch.readFrames(&client, req)
	go watch.writeRequests(watchCreateRequest{
		Key: []byte(prefix), End: prefixEnd(prefix),
		StartRevision: after.Revision + 1, ID: prefixWatchID,
	})
	return watch, nil
}

func (w *etcdPrefixWatch) Close() error {
	w.cancel()
	_ = w.read.Close()
	_ = w.write.Close()
	w.io.Wait()
	return nil
}

func (w *etcdPrefixWatch) writeRequests(create watchCreateRequest) {
	defer w.io.Done()
	defer w.write.Close()
	request := struct {
		Create watchCreateRequest `json:"create_request"`
	}{Create: create}
	if err := json.NewEncoder(w.write).Encode(request); err != nil {
		return
	}
	progress := []byte("{\"progress_request\":{}}\n")
	for {
		select {
		case <-w.ctx.Done():
			return
		case <-w.notify:
			if _, err := w.write.Write(progress); err != nil {
				return
			}
		}
	}
}

func (w *etcdPrefixWatch) readFrames(client *http.Client, req *http.Request) {
	defer w.io.Done()
	defer close(w.frames)
	defer w.cancel()
	defer w.read.Close()
	if err := scanWatchFrames(client, req, w.frames); err != nil {
		w.readError.Store(&watchReadError{err})
	}
}

func scanWatchFrames(client *http.Client, req *http.Request, frames chan<- *wireWatchFrame) error {
	reply, err := client.Do(req)
	if err != nil {
		return err
	}
	defer reply.Body.Close()
	if reply.StatusCode != http.StatusOK {
		return fmt.Errorf("etcd watch HTTP %d", reply.StatusCode)
	}
	scanner := bufio.NewScanner(reply.Body)
	scanner.Buffer(make([]byte, 4<<10), maxWatchFrameBytes)
	scanner.Split(splitWatchFrame)
	for scanner.Scan() {
		var m struct {
			Result *wireWatchFrame `json:"result"`
			Error  json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &m); err != nil || m.Result == nil || len(m.Error) != 0 {
			return errors.New("invalid etcd watch envelope")
		}
		if len(m.Result.Events) > maxWatchPendingEvents {
			return ErrReadLimit
		}
		select {
		case <-req.Context().Done():
			return nil
		case frames <- m.Result:
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return ErrReadLimit
		}
		return err
	}
	return io.ErrUnexpectedEOF
}

// The gateway flushes exactly one newline-terminated object per frame. A
// disconnected stream must not turn a trailing, unflushed object into a proof.
func splitWatchFrame(data []byte, eof bool) (int, []byte, error) {
	if end := bytes.IndexByte(data, '\n'); end >= 0 {
		return end + 1, data[:end], nil
	}
	if eof && len(data) != 0 {
		return 0, nil, io.ErrUnexpectedEOF
	}
	return 0, nil, nil
}

func (w *etcdPrefixWatch) Through(ctx context.Context, target PrefixWatchPosition) (_ []PrefixWatchEvent, err error) {
	defer func() {
		if err != nil {
			w.pending = nil
			w.pendingBytes = 0
			_ = w.Close()
		}
	}()
	if target.ClusterID != w.clusterID || target.Revision < w.through {
		return nil, fmt.Errorf("%w: wrong cluster or decreasing prefix watch position", ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, maxWatchProofWait)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := w.streamError(); err != nil {
		return nil, err
	}
	if w.progress >= target.Revision {
		return w.takeThrough(target.Revision), nil
	}

	requestProgress := func() {
		if w.created {
			select {
			case w.notify <- struct{}{}:
			default:
			}
		}
	}
	requestProgress()
	retry := time.NewTicker(watchProgressRetry)
	defer retry.Stop()
	for w.progress < target.Revision {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-w.ctx.Done():
			return nil, w.streamError()
		case <-retry.C:
			// An etcd member can ignore progress until its watcher catches up.
			requestProgress()
		case frame, ok := <-w.frames:
			if !ok {
				return nil, w.streamError()
			}
			alreadyCreated := w.created
			if err := w.consume(frame); err != nil {
				return nil, err
			}
			if !alreadyCreated {
				requestProgress()
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := w.streamError(); err != nil {
		return nil, err
	}
	return w.takeThrough(target.Revision), nil
}

func (w *etcdPrefixWatch) streamError() error {
	if failure := w.readError.Load(); failure != nil {
		return errors.Join(ErrUnavailable, failure.err)
	}
	if err := w.ctx.Err(); err != nil {
		return errors.Join(ErrUnavailable, err)
	}
	return nil
}

func (w *etcdPrefixWatch) consume(m *wireWatchFrame) error {
	clusterID, err := strconv.ParseUint(string(m.Header.ClusterID), 10, 64)
	if err != nil || clusterID == 0 {
		return fmt.Errorf("%w: invalid prefix watch cluster", ErrUnavailable)
	}
	if clusterID != w.clusterID {
		return ErrWatchClusterMismatch
	}
	if m.Canceled && m.ID == prefixWatchID && m.CompactRevision > 0 && !m.Created && !m.Fragment && len(m.Events) == 0 {
		return ErrSnapshotCompacted
	}
	if m.Canceled || m.Fragment || m.CompactRevision != 0 || m.Header.Revision <= 0 {
		return fmt.Errorf("%w: canceled, fragmented or invalid prefix watch frame", ErrUnavailable)
	}
	if m.Created && !w.created && m.ID == prefixWatchID && len(m.Events) == 0 {
		w.created = true
		return nil
	}
	if !w.created || m.Created {
		return fmt.Errorf("%w: unexpected prefix watch creation order", ErrUnavailable)
	}
	if m.ID == prefixWatchProgressID && len(m.Events) == 0 {
		if m.Header.Revision < w.progress {
			return fmt.Errorf("%w: decreasing prefix watch progress", ErrUnavailable)
		}
		w.progress = m.Header.Revision
		return nil
	}
	if m.ID != prefixWatchID || len(m.Events) == 0 {
		return fmt.Errorf("%w: unrecognized prefix watch frame", ErrUnavailable)
	}
	return w.consumeEvents(m)
}

func (w *etcdPrefixWatch) consumeEvents(m *wireWatchFrame) error {
	if len(m.Events) > maxWatchPendingEvents-len(w.pending) {
		return ErrReadLimit
	}
	// Fragmentation was not requested. A revision may contain several
	// keys, but it must be complete in one frame and never repeat a key.
	revision := w.lastEvent
	var keys map[string]struct{}
	for i, raw := range m.Events {
		row := raw.KV
		key := string(row.Key)
		deleted := raw.Type == "DELETE"
		if !strings.HasPrefix(key, w.prefix) || row.Revision <= w.progress ||
			row.Revision > m.Header.Revision || row.Revision < revision ||
			(i == 0 && row.Revision == revision) || row.LeaseID < 0 ||
			(!deleted && raw.Type != "" && raw.Type != "PUT") || (deleted && (len(row.Data) != 0 || row.LeaseID != 0)) {
			return fmt.Errorf("%w: invalid prefix watch event order or value", ErrUnavailable)
		}
		if row.Revision != revision {
			clear(keys)
			revision = row.Revision
		}
		if len(m.Events) > 1 {
			if keys == nil {
				keys = make(map[string]struct{}, len(m.Events))
			}
			if _, duplicate := keys[key]; duplicate {
				return fmt.Errorf("%w: duplicated prefix watch event key", ErrUnavailable)
			}
			keys[key] = struct{}{}
		}
		size := len(key) + len(row.Data)
		if size > maxWatchPendingBytes-w.pendingBytes {
			return ErrReadLimit
		}
		w.pendingBytes += size
		w.pending = append(w.pending, PrefixWatchEvent{
			Value:   Value{Key: key, Data: row.Data, Revision: row.Revision, LeaseID: row.LeaseID},
			Deleted: deleted,
		})
	}
	w.lastEvent = revision
	return nil
}

func (w *etcdPrefixWatch) takeThrough(revision int64) []PrefixWatchEvent {
	w.through = revision
	count := 0
	for count < len(w.pending) && w.pending[count].Value.Revision <= revision {
		v := w.pending[count].Value
		w.pendingBytes -= len(v.Key) + len(v.Data)
		count++
	}
	if count == 0 {
		return nil
	}
	if count == len(w.pending) {
		result := w.pending
		w.pending = nil
		return result
	}
	result := append([]PrefixWatchEvent(nil), w.pending[:count]...)
	left := copy(w.pending, w.pending[count:])
	clear(w.pending[left:])
	w.pending = w.pending[:left]
	return result
}
