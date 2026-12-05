//go:build !linux

package dbx

import "syscall"

// setUserTimeout is a no-op where TCP_USER_TIMEOUT does not exist; the
// services run on Linux.
func setUserTimeout(_, _ string, _ syscall.RawConn) error { return nil }
