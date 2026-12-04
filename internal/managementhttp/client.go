package managementhttp

import (
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"distributed_world_engine/internal/transporttls"
	v1 "distributed_world_engine/management/v1"
)

type ClientSettings struct {
	Origin    string `json:"origin"`
	TokenFile string `json:"tokenFile,omitempty"`
	CAFile    string `json:"caFile,omitempty"`
	CertFile  string `json:"certFile,omitempty"`
	KeyFile   string `json:"keyFile,omitempty"`
}

// Connect builds a direct Management client. Remote access and credentials
// require HTTPS so the configured authority can be validated.
func (s ClientSettings) Connect() (*v1.Client, func(), error) {
	origin, err := url.Parse(s.Origin)
	if err != nil || origin.Hostname() == "" || origin.User != nil ||
		(origin.Path != "" && origin.Path != "/") || origin.RawQuery != "" || origin.Fragment != "" {
		return nil, nil, errors.New("Management endpoint must be an HTTP(S) origin")
	}
	host, ipErr := netip.ParseAddr(origin.Hostname())
	loopback := ipErr == nil && host.IsLoopback() && host.Zone() == ""
	explicit := s.TokenFile != "" || s.CAFile != "" || s.CertFile != "" || s.KeyFile != ""
	if !loopback && s.TokenFile == "" {
		return nil, nil, errors.New("remote Management requires HTTPS credentials")
	}
	if origin.Scheme != "https" && (origin.Scheme != "http" || !loopback || explicit) {
		return nil, nil, errors.New("credentials and remote Management require HTTPS")
	}
	if ipErr == nil && (host.Zone() != "" || host.IsUnspecified() || host.IsMulticast() || host.IsLinkLocalUnicast()) {
		return nil, nil, errors.New("invalid Management endpoint address")
	}
	var token string
	if s.TokenFile != "" {
		token, err = readToken(s.TokenFile)
		if err != nil {
			return nil, nil, err
		}
	}

	base := &http.Transport{DialContext: (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxConnsPerHost: 4, MaxResponseHeaderBytes: 16 << 10}
	tlsSettings := transporttls.Client{CAFile: s.CAFile, CertFile: s.CertFile, KeyFile: s.KeyFile}
	client, err := tlsSettings.HTTP(&http.Client{Transport: base})
	if err != nil {
		return nil, nil, err
	}
	closeIdle := client.CloseIdleConnections
	if token != "" {
		client.Transport = bearerTransport{base: client.Transport, origin: origin, token: token}
	}
	result, err := v1.NewClient(s.Origin, client)
	if err != nil {
		return nil, nil, err
	}
	return result, closeIdle, nil
}

func readToken(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", errors.New("could not open Management token file")
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1024 {
		return "", errors.New("Management token must be stored in a bounded regular file")
	}
	value, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil || len(value) > 1024 {
		return "", errors.New("could not read Management credential")
	}
	token := strings.TrimSpace(string(value))
	if !validToken(token) {
		return "", errors.New("invalid Management credential format")
	}
	return token, nil
}

func validToken(token string) bool {
	return len(token) >= 32 && len(token) <= 128 && strings.IndexFunc(token, func(r rune) bool {
		return r <= 32 || r >= 127
	}) == -1
}

type bearerTransport struct {
	base   http.RoundTripper
	origin *url.URL
	token  string
}

func (t bearerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme != t.origin.Scheme || request.URL.Host != t.origin.Host {
		return nil, errors.New("Management credential origin changed")
	}
	secured := request.Clone(request.Context())
	secured.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(secured)
}

func (t bearerTransport) CloseIdleConnections() {
	if transport, ok := t.base.(interface{ CloseIdleConnections() }); ok {
		transport.CloseIdleConnections()
	}
}
