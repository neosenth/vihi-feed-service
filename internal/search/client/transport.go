package client

import (
	"crypto/tls"
	"net"
	"net/http"
	"time"

	"golang.org/x/net/http2"
)

// newHTTP2Client returns an HTTP client that uses HTTP/2 cleartext (h2c).
// Backend services (user, video) use h2c; gRPC protocol requires HTTP/2,
// so without this the search service would get 505 HTTP Version Not Supported.
func newHTTP2Client(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: &http2.Transport{
			AllowHTTP: true,
			DialTLS: func(network, addr string, _ *tls.Config) (net.Conn, error) {
				return net.Dial(network, addr)
			},
		},
	}
}
