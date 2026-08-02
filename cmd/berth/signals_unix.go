//go:build aix || darwin || dragonfly || freebsd || hurd || illumos || ios || linux || netbsd || openbsd || solaris

package main

import (
	"os"
	"syscall"
)

func platformShutdownSignals() []os.Signal {
	return []os.Signal{syscall.SIGTERM}
}
