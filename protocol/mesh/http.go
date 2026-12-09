package mesh

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const MaxBody = 8 << 20

type HTTPError struct {
	Status       int    `json:"-"`
	Code         string `json:"code"`
	Message      string `json:"message"`
	missingRoute bool
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("mesh HTTP %d %s: %s", e.Status, e.Code, e.Message)
}

// MissingRoute reports a standard ServeMux rejection on a trusted HTTP hop.
func (e *HTTPError) MissingRoute() bool { return e.missingRoute }

func ValidEndpoint(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != "" &&
		u.User == nil && u.RawQuery == "" && u.Fragment == "" && !u.ForceQuery &&
		(u.Path == "" || u.Path == "/") && u.RawPath == ""
}

func Authorized(r *http.Request, secret string) bool {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return ok && secret != "" && subtle.ConstantTimeCompare([]byte(key), []byte(secret)) == 1
}

func Decode(w http.ResponseWriter, r *http.Request, dst any) error {
	return decodeJSON(http.MaxBytesReader(w, r.Body, MaxBody), dst)
}

func decodeJSON(body io.Reader, dst any) error {
	d := json.NewDecoder(body)
	d.DisallowUnknownFields()
	if err := d.Decode(dst); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}

func WriteJSON(w http.ResponseWriter, status int, value any) int {
	data, err := json.Marshal(value)
	if err != nil || len(data) >= MaxBody {
		WriteError(w, http.StatusServiceUnavailable, "response_limit", "mesh response exceeds encoding limits")
		return 0
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	written, _ := w.Write(data)
	return written
}

func WriteError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(HTTPError{Code: code, Message: message})
}

func NewHTTPClient() *http.Client {
	transport := http.DefaultTransport
	if defaults, ok := transport.(*http.Transport); ok {
		// Preserve the existing transport settings without mutating global
		// defaults. Concurrent tick and command bursts reuse idle sockets.
		pooled := defaults.Clone()
		pooled.MaxIdleConns = 256
		pooled.MaxIdleConnsPerHost = 32
		pooled.MaxConnsPerHost = 64
		transport = pooled
	}
	return &http.Client{
		Timeout:   3 * time.Second,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func Call(ctx context.Context, client *http.Client, endpoint, path, secret string, input, output any) error {
	_, err := call(ctx, client, endpoint, path, secret, input, output)
	return err
}

// CallReplica reads a successful regular replica response and its application body size.
func CallReplica(ctx context.Context, client *http.Client, endpoint, secret string, input ReplicaRequest, output *ReplicaFrame) (int, error) {
	return call(ctx, client, endpoint, "/internal/v1/replica", secret, input, output)
}

// CallLeasedReplica reports the decoded HTTP application body size for a
// successful lease response. Transport and request bytes are separate.
func CallLeasedReplica(ctx context.Context, client *http.Client, endpoint, secret string, input LeasedReplicaRequest, output *ReplicaFrame) (int, error) {
	return call(ctx, client, endpoint, LeasedReplicaPath, secret, input, output)
}

func call(ctx context.Context, client *http.Client, endpoint, path, secret string, input, output any) (int, error) {
	return callWithResponseHeader(ctx, client, endpoint, path, secret, input, output, "", nil)
}

func callWithResponseHeader(ctx context.Context, client *http.Client, endpoint, path, secret string, input, output any,
	header string, value *string,
) (int, error) {
	return callHTTP(ctx, client, endpoint, path, secret, input, output, nil, responseHeader{name: header, destination: value})
}

type responseHeader struct {
	name        string
	destination *string
}

func callHTTP(ctx context.Context, client *http.Client, endpoint, path, secret string, input, output any,
	requestHeaders http.Header, responseHeaders ...responseHeader,
) (int, error) {
	if !ValidEndpoint(endpoint) || !strings.HasPrefix(path, "/") {
		return 0, errors.New("invalid mesh endpoint")
	}
	data, err := json.Marshal(input)
	if err != nil {
		return 0, err
	}
	if len(data) > MaxBody {
		return 0, errors.New("mesh request exceeds encoding limits")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(endpoint, "/")+path, bytes.NewReader(data))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Content-Type", "application/json")
	for key, values := range requestHeaders {
		for _, value := range values {
			req.Header.Add(key, value)
		}
	}

	response, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, MaxBody+1))
	if err != nil {
		return 0, err
	}
	if len(raw) > MaxBody {
		return 0, errors.New("mesh response exceeds decoding limits")
	}
	if response.StatusCode/100 != 2 {
		failure := &HTTPError{Status: response.StatusCode, Code: "http_error", Message: http.StatusText(response.StatusCode)}
		_ = json.Unmarshal(raw, failure)
		failure.missingRoute = standardMissingRoute(response, raw)
		return 0, failure
	}
	if output != nil {
		if err := decodeJSON(bytes.NewReader(raw), output); err != nil {
			return len(raw), err
		}
	}
	for _, capture := range responseHeaders {
		if capture.destination != nil {
			*capture.destination = response.Header.Get(capture.name)
		}
	}
	return len(raw), nil
}

func standardMissingRoute(response *http.Response, body []byte) bool {
	if response.Header.Get("Content-Type") != "text/plain; charset=utf-8" {
		return false
	}
	switch response.StatusCode {
	case http.StatusNotFound:
		return bytes.Equal(body, []byte("404 page not found\n"))
	case http.StatusMethodNotAllowed:
		return response.Header.Get("Allow") != "" && bytes.Equal(body, []byte("Method Not Allowed\n"))
	default:
		return false
	}
}
