// Package transporttls configures direct TLS for process listeners and clients.
package transporttls

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
)

// Server configures the certificate presented by a process listener.
type Server struct {
	CertFile string
	KeyFile  string
}

func (s *Server) Bind(flags *flag.FlagSet) {
	flags.StringVar(&s.CertFile, "tls-cert-file", "", "PEM listener certificate chain, enables HTTPS with -tls-key-file")
	flags.StringVar(&s.KeyFile, "tls-key-file", "", "PEM listener private key")
}

func (s Server) Load() (*tls.Config, error) {
	if s.CertFile == "" && s.KeyFile == "" {
		return nil, nil
	}
	if s.CertFile == "" || s.KeyFile == "" {
		return nil, errors.New("provide both -tls-cert-file and -tls-key-file")
	}
	pair, err := tls.LoadX509KeyPair(s.CertFile, s.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load listener certificate: %w", err)
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}}, nil
}

// Serve uses the preloaded server TLS configuration when supplied.
func Serve(server *http.Server, listener net.Listener) error {
	if server.TLSConfig == nil {
		return server.Serve(listener)
	}
	return server.ServeTLS(listener, "", "")
}

// Client optionally replaces the system roots and presents a client key pair.
type Client struct {
	CAFile   string
	CertFile string
	KeyFile  string
}

func (c *Client) BindStore(flags *flag.FlagSet) {
	flags.StringVar(&c.CAFile, "store-ca-file", "", "PEM trust roots for HTTPS authority endpoints")
	flags.StringVar(&c.CertFile, "store-cert-file", "", "PEM authority client certificate chain for mTLS")
	flags.StringVar(&c.KeyFile, "store-key-file", "", "PEM authority client private key for mTLS")
}

func (c Client) Configured() bool {
	return c.CAFile != "" || c.CertFile != "" || c.KeyFile != ""
}

// AuthorityHTTP confines explicit authority TLS configuration to HTTPS origins.
func (c Client) AuthorityHTTP(base *http.Client, endpoints []string) (*http.Client, error) {
	if !c.Configured() {
		return base, nil
	}
	if len(endpoints) == 0 {
		return nil, errors.New("authority TLS options require authority endpoints")
	}
	for _, endpoint := range endpoints {
		origin, err := url.Parse(endpoint)
		if err != nil || origin.Scheme != "https" || origin.Hostname() == "" {
			return nil, errors.New("authority TLS options require HTTPS endpoints")
		}
	}
	return c.HTTP(base)
}

// HTTP clones a client and its HTTP transport. Explicit trust is direct and
// verifies the remote hostname. An absent configuration leaves the client alone.
func (c Client) HTTP(base *http.Client) (*http.Client, error) {
	if !c.Configured() {
		return base, nil
	}
	if (c.CertFile == "") != (c.KeyFile == "") {
		return nil, errors.New("provide both authority client certificate and key")
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.CAFile != "" {
		data, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read client trust roots: %w", err)
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(data) {
			return nil, errors.New("client trust roots contain no PEM certificate")
		}
	}
	if c.CertFile != "" {
		pair, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("load authority client certificate: %w", err)
		}
		config.Certificates = []tls.Certificate{pair}
	}
	if base == nil {
		base = http.DefaultClient
	}
	original := base.Transport
	if original == nil {
		original = http.DefaultTransport
	}
	transport, ok := original.(*http.Transport)
	if !ok {
		return nil, errors.New("explicit TLS requires a standard HTTP transport")
	}
	configured := transport.Clone()
	configured.Proxy = nil
	configured.TLSClientConfig = config
	client := *base
	client.Transport = configured
	return &client, nil
}
