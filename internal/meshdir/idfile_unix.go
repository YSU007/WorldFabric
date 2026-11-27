//go:build linux || darwin

package meshdir

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func lockIDFile(path string) (*os.File, error) {
	fd, err := syscall.Open(path, syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_CLOEXEC, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open entity sequence lock: %w", err)
	}
	file := os.NewFile(uintptr(fd), path)
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w: entity sequence is locked", ErrConflict)
		}
		return nil, fmt.Errorf("lock entity sequence: %w", err)
	}
	return file, nil
}
