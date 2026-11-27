package meshnode

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/url"
	"time"

	"distributed_world_engine/protocol/mesh"
)

const sealedReadyPath = "/internal/v4/ready-sealed"

// Unlike the ID-only Ready RPC, this request carries complete private rows.
const sealedReadyBodyLimit = 128 << 10

func (n *Node) callBatchReady(ctx context.Context, batch tickHandoffBatch) error {
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if n.config.DurableSealedReady && allowsSealedReadyEndpoint(batch.target.Endpoint) {
		if notice, ok := batch.prepared.SealedReady(batch.notice); ok {
			client := *n.http
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			err := mesh.Call(attempt, &client, batch.target.Endpoint, sealedReadyPath, n.config.Secret, notice, nil)
			if !unsupportedSealedReady(err) {
				return err
			}
		}
	}
	return mesh.Call(attempt, n.http, batch.target.Endpoint, readyBatchPath, n.config.Secret, batch.notice, nil)
}

func allowsSealedReadyEndpoint(endpoint string) bool {
	parsed, err := url.Parse(endpoint)
	return err == nil && (parsed.Scheme == "https" || (parsed.Scheme == "http" && net.ParseIP(parsed.Hostname()).IsLoopback()))
}

func unsupportedSealedReady(err error) bool {
	var failure *mesh.HTTPError
	// The standard router emits a plain error for an unregistered path.
	// A structured 404 could already be the result from the authority store.
	return errors.As(err, &failure) && failure.Code == "http_error" &&
		(failure.Status == http.StatusNotFound || failure.Status == http.StatusMethodNotAllowed)
}

func (n *Node) handleSealedReady(w http.ResponseWriter, r *http.Request) {
	host, _, _ := net.SplitHostPort(r.RemoteAddr)
	if r.TLS == nil && !net.ParseIP(host).IsLoopback() {
		http.NotFound(w, r)
		return
	}
	if n.store == nil {
		writeResult(w, mesh.Empty{}, ErrPersistentMode)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, sealedReadyBodyLimit)
	var notice mesh.SealedReadyNotice
	if readRequest(w, r, n.config.Secret, &notice) {
		writeResult(w, mesh.Empty{}, n.store.ReadyTickHandoffBatch(r.Context(), n.member, notice))
	}
}
