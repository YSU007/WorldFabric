//go:build !linux && !darwin

package meshdir

import (
	"errors"
	"os"
)

func lockIDFile(_ string) (*os.File, error) {
	return nil, errors.New("persistent entity sequence locking requires Linux or macOS")
}
