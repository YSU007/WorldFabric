//go:build !linux && !darwin

package studio

import (
	"errors"
	"os"
)

func lockOperationAudit(_ string) (*os.File, error) {
	return nil, errors.New("operation audit file locking requires Linux or macOS")
}
