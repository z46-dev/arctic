//go:build !js

package arctic

import (
	"crypto/tls"
	"net/http"

	"github.com/coder/websocket"
)

// configureWebSocketTLS applies custom trust and client certificate settings to native dials.
func configureWebSocketTLS(options *websocket.DialOptions, config *tls.Config) {
	if config == nil {
		return
	}

	var transport *http.Transport
	if transport, _ = http.DefaultTransport.(*http.Transport); transport != nil {
		transport = transport.Clone()
	} else {
		transport = &http.Transport{}
	}

	transport.TLSClientConfig = config.Clone()
	options.HTTPClient = &http.Client{Transport: transport}
}
