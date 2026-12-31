//go:build !windows

package disk

import (
	"errors"
	"syscall"
)

// noSpace reports whether the volume is full.
func noSpace(err error) bool { return errors.Is(err, syscall.ENOSPC) }
