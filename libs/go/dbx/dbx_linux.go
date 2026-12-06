//go:build linux

package dbx

import (
	"syscall"
	"time"
)

// tcpUserTimeoutOption is TCP_USER_TIMEOUT from linux/tcp.h. The syscall
// package does not define it on every Linux architecture.
const tcpUserTimeoutOption = 0x12

func setUserTimeout(_, _ string, c syscall.RawConn) error {
	var sockErr error
	if err := c.Control(func(fd uintptr) {
		sockErr = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeoutOption,
			int(tcpUserTimeout/time.Millisecond))
	}); err != nil {
		return err
	}
	return sockErr
}
