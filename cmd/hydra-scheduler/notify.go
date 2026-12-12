package main

import (
	"net"
	"os"
)

// sdNotify tells systemd about the service's state when it runs
// as a Type=notify unit: READY=1 once it consumes, STOPPING=1
// when it starts to shut down. It does nothing elsewhere
// (NOTIFY_SOCKET unset), as in a container.
//
// It is the sd_notify protocol: one datagram to the unix socket
// NOTIFY_SOCKET names, "@" standing for the abstract namespace.
func sdNotify(state string) error {
	socket := os.Getenv("NOTIFY_SOCKET")
	if socket == "" {
		return nil
	}
	if socket[0] == '@' {
		socket = "\x00" + socket[1:]
	}
	conn, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: socket, Net: "unixgram"})
	if err != nil {
		return err
	}

	defer func() { _ = conn.Close() }()
	_, err = conn.Write([]byte(state))
	return err
}
