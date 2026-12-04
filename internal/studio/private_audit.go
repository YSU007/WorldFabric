package studio

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
)

func readPrivateAudit(path string, target any) (bool, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > maxStudioAuditFile {
		return false, errors.New("operation audit requires a bounded private regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()
	decoder := json.NewDecoder(io.LimitReader(file, maxStudioAuditFile+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return false, err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return false, errors.New("operation audit contains extra data")
	}
	return true, nil
}

// writePrivateAudit reports whether rename took effect, even if syncing the
// parent directory subsequently fails.
func writePrivateAudit(path string, value any) (bool, error) {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return false, err
	}
	defer dir.Close()
	temp, err := os.CreateTemp(dir.Name(), ".studio-operation-audit-*")
	if err != nil {
		return false, err
	}
	defer os.Remove(temp.Name())
	if err := json.NewEncoder(temp).Encode(value); err != nil {
		_ = temp.Close()
		return false, err
	}
	stat, err := temp.Stat()
	if err == nil && stat.Size() > maxStudioAuditFile {
		err = errors.New("operation audit exceeds size limit")
	}
	if err == nil {
		err = temp.Sync()
	}
	if err = errors.Join(err, temp.Close()); err != nil {
		return false, err
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return false, err
	}
	return true, dir.Sync()
}
