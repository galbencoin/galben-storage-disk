package disk

import (
	"errors"
	"syscall"

	"golang.org/x/sys/windows"
)

// noSpace reports whether the volume is full. Windows uses its own codes, which
// never match ENOSPC.
func noSpace(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) || errors.Is(err, syscall.ENOSPC)
}
