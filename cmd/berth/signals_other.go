//go:build !aix && !darwin && !dragonfly && !freebsd && !hurd && !illumos && !ios && !linux && !netbsd && !openbsd && !solaris

package main

import "os"

func platformShutdownSignals() []os.Signal {
	return nil
}
