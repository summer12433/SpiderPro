//go:build !linux

package controlplane

import (
	"errors"
	"net"
)

func peerCredentials(net.Conn) (PeerCredentials, error) {
	return PeerCredentials{}, errors.New("CONTROL_LOCAL_UNSUPPORTED_PLATFORM")
}

func isConnRefused(error) bool {
	return false
}
