package connection

import (
	"net/http"
	"strings"
	"time"

	"github.com/xiron-runtime/xiron/shared/types/apitoken"
)

// NewRemote returns a client for a Xiron Engine API reachable over HTTP.
//
// A remote endpoint is reachable by anything that can route to it, so the
// daemon refuses to serve TCP without a token and this client refuses to call
// one without presenting it. The credential comes from XIRON_API_TOKEN, with XIRON_API_TOKEN retained as
// a migration fallback, since there is no local token file on a remote host.
func NewRemote(endpoint string) Connection {
	endpoint = strings.TrimRight(endpoint, "/")
	transport := NewHTTPTransport(&http.Client{Timeout: 60 * time.Second}, endpoint)
	if token := apitoken.TokenFromEnvironment(); token != "" {
		transport.WithToken(token)
	}
	return New(transport)
}
