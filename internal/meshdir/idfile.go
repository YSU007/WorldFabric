package meshdir

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

type idFile struct {
	path string
	lock *os.File
	dir  *os.File
}

// NewWithIDFile preserves the allocated ID high-water mark across restarts. It
// holds an exclusive file lock until Close, even while replacing the data file.
func NewWithIDFile(assignments []mesh.Assignment, secret, path string) (*Directory, error) {
	d, err := New(assignments, secret)
	if err != nil {
		return nil, err
	}
	file, next, err := openIDFile(path)
	if err != nil {
		return nil, err
	}
	d.sequence, d.next, d.recoveredThrough = file, next, next
	return d, nil
}

// Close releases the sequence lock. Stop serving HTTP before calling Close.
func (d *Directory) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	d.closed = true
	if d.sequence == nil {
		return nil
	}
	return d.sequence.close()
}

func openIDFile(path string) (*idFile, foundation.EntityID, error) {
	if path == "" {
		return nil, 0, fmt.Errorf("%w: entity sequence path is required", ErrInvalid)
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, 0, fmt.Errorf("resolve sequence path: %w", err)
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, 0, fmt.Errorf("resolve sequence parent: %w", err)
	}
	file := &idFile{path: filepath.Join(parent, filepath.Base(path))}
	file.lock, err = lockIDFile(file.path + ".lock")
	if err != nil {
		return nil, 0, err
	}
	file.dir, err = os.Open(parent)
	if err != nil {
		_ = file.lock.Close()
		return nil, 0, fmt.Errorf("open sequence parent: %w", err)
	}
	next, err := file.read()
	if err != nil {
		return nil, 0, errors.Join(err, file.close())
	}
	return file, next, nil
}

func (f *idFile) read() (foundation.EntityID, error) {
	stat, err := os.Lstat(f.path)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("stat entity sequence: %w", err)
	}
	if !stat.Mode().IsRegular() {
		return 0, errors.New("entity sequence is not a regular file")
	}
	file, err := os.Open(f.path)
	if err != nil {
		return 0, fmt.Errorf("open entity sequence: %w", err)
	}
	defer file.Close()
	const maxStoredID = 21 // 20 decimal digits and a newline.
	value, err := io.ReadAll(io.LimitReader(file, maxStoredID+1))
	if err != nil {
		return 0, fmt.Errorf("read entity sequence: %w", err)
	}
	digits, newline := strings.CutSuffix(string(value), "\n")
	count, err := strconv.ParseUint(digits, 10, 64)
	if len(value) > maxStoredID || !newline || err != nil || strconv.FormatUint(count, 10) != digits {
		return 0, errors.New("invalid entity sequence file")
	}
	return foundation.EntityID(count), nil
}

func (f *idFile) store(next foundation.EntityID) error {
	temp, err := os.CreateTemp(filepath.Dir(f.path), ".entity-sequence-*")
	if err != nil {
		return fmt.Errorf("create entity sequence: %w", err)
	}
	defer os.Remove(temp.Name())
	_, err = temp.WriteString(strconv.FormatUint(uint64(next), 10) + "\n")
	if err == nil {
		err = temp.Sync()
	}
	if err = errors.Join(err, temp.Close()); err != nil {
		return fmt.Errorf("write entity sequence: %w", err)
	}
	if err := os.Rename(temp.Name(), f.path); err != nil {
		return fmt.Errorf("commit entity sequence: %w", err)
	}
	if err := f.dir.Sync(); err != nil {
		return fmt.Errorf("sync entity sequence parent: %w", err)
	}
	return nil
}

func (f *idFile) close() error {
	return errors.Join(f.dir.Close(), f.lock.Close())
}
