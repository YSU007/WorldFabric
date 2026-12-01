//go:build !etcdgrpc

package authoritykv

import (
	"crypto/tls"
	"fmt"
	"time"
)

func newNativeKV(_ []string, _ *tls.Config, _ time.Duration) (nativeKVTransport, error) {
	return nil, fmt.Errorf("%w: etcd_native_kv requires the etcdgrpc build", ErrInvalid)
}
