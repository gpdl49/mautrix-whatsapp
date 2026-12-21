package callvideo

import (
	"sync"

	"golang.org/x/sys/unix"
)

// An empty child environment alone doesn't protect the parent's initial
// environment in procfs. This is process-wide, including for later calls.
var protectParent = sync.OnceValue(func() error {
	return unix.Prctl(unix.PR_SET_DUMPABLE, 0, 0, 0, 0)
})
