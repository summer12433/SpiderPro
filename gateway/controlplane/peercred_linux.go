//go:build linux

package controlplane

import (
	"errors"
	"net"

	"golang.org/x/sys/unix"
)

func peerCredentials(conn net.Conn) (PeerCredentials, error) {
	unixConn, ok := conn.(*net.UnixConn)
	if !ok {
		return PeerCredentials{}, errors.New("not a unix connection")
	}
	var result PeerCredentials
	raw, err := unixConn.SyscallConn()
	if err != nil {
		return result, err
	}
	var controlErr error
	if err := raw.Control(func(fd uintptr) {
		credentials, err := unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		if err != nil {
			controlErr = err
			return
		}
		result = PeerCredentials{PID: uint32(credentials.Pid), UID: credentials.Uid, GID: credentials.Gid}
	}); err != nil {
		return result, err
	}
	if controlErr != nil {
		return result, controlErr
	}
	return result, nil
}

func isConnRefused(err error) bool {
	return errors.Is(err, unix.ECONNREFUSED)
}
