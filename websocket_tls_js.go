//go:build js

package arctic

import (
	"crypto/tls"

	"github.com/coder/websocket"
)

// configureWebSocketTLS leaves TLS verification to the browser for WebAssembly clients.
func configureWebSocketTLS(_ *websocket.DialOptions, _ *tls.Config) {}
