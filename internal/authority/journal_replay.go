package authority

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"distributed_world_engine/internal/authoritykv"
)

const (
	maxJournalKeyBytes   = 1024 // A namespace and command ID each encode at most 256 bytes.
	maxJournalValueBytes = 32 << 20
)

type journalReplayOptions struct {
	pageSize int
	fanIn    int
	tempRoot string
}

// replayPagedJournal scans by key at one storage revision, then visits by
// commit revision. Every run initially holds at most one response page.
func (s *Store) replayPagedJournal(ctx context.Context, pager authoritykv.SnapshotPager, prefix string, after int64,
	visit func(JournalEntry) error, options journalReplayOptions,
) (int64, error) {
	last := after
	err := s.consumePagedJournal(ctx, pager, prefix, journalReplayPosition{revision: after}, options, func(next nextJournalValue) error {
		var err error
		last, err = s.deliverJournal(ctx, prefix, after, next, visit)
		return err
	})
	return last, err
}

func (s *Store) consumePagedJournal(ctx context.Context, pager authoritykv.SnapshotPager, prefix string,
	position journalReplayPosition, options journalReplayOptions, consume func(nextJournalValue) error,
) (err error) {
	if options.pageSize < 1 || options.fanIn < 2 {
		return ErrConflict
	}
	var dir, afterKey string
	var snapshot int64
	runCount := 0
	defer func() {
		if dir != "" {
			err = errors.Join(err, os.RemoveAll(dir))
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		page, err := pager.ReadSnapshotPage(ctx, prefix, afterKey, snapshot, options.pageSize)
		if err != nil {
			return err
		}
		if snapshot == 0 {
			snapshot = page.Revision
		}
		if snapshot <= 0 || page.Revision != snapshot || len(page.Values) > options.pageSize ||
			(len(page.Values) == 0 && (page.More || afterKey != "")) {
			return errors.New("invalid journal snapshot page")
		}
		for _, row := range page.Values {
			if row.Key <= afterKey || !strings.HasPrefix(row.Key, prefix) || row.Revision <= 0 || row.Revision > snapshot {
				return errors.New("invalid journal snapshot row")
			}
			afterKey = row.Key
		}
		values := slices.DeleteFunc(page.Values, func(row authoritykv.Value) bool { return !position.includes(row) })
		if !page.More && runCount == 0 {
			slices.SortFunc(values, journalOrder)
			return consume(journalSliceReader(values))
		}
		if len(values) != 0 {
			if dir == "" {
				dir, err = os.MkdirTemp(options.tempRoot, "dwe-journal-")
				if err != nil {
					return err
				}
			}
			slices.SortFunc(values, journalOrder)
			if err := writeJournalRun(ctx, journalRunPath(dir, 0, runCount), journalSliceReader(values)); err != nil {
				return err
			}
			runCount++
		}
		if !page.More {
			break
		}
	}

	pass, runCount, err := compactJournalRuns(ctx, dir, runCount, options.fanIn)
	if err != nil {
		return err
	}
	merge, err := openJournalMerge(dir, pass, 0, runCount)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, merge.close()) }()
	return consume(merge.next)
}

func journalSliceReader(values []authoritykv.Value) nextJournalValue {
	index := 0
	return func() (authoritykv.Value, error) {
		if index == len(values) {
			return authoritykv.Value{}, io.EOF
		}
		row := values[index]
		index++
		return row, nil
	}
}

func journalRunPath(dir string, pass, run int) string {
	return filepath.Join(dir, fmt.Sprintf("pass-%d-run-%d", pass, run))
}

func compactJournalRuns(ctx context.Context, dir string, count, fanIn int) (int, int, error) {
	pass := 0
	for count > fanIn {
		outputs := 0
		for first := 0; first < count; first += fanIn {
			if err := ctx.Err(); err != nil {
				return 0, 0, err
			}
			end := min(first+fanIn, count)
			merge, err := openJournalMerge(dir, pass, first, end)
			if err != nil {
				return 0, 0, err
			}
			writeErr := writeJournalRun(ctx, journalRunPath(dir, pass+1, outputs), merge.next)
			if err := errors.Join(writeErr, merge.close()); err != nil {
				return 0, 0, err
			}
			for run := first; run < end; run++ {
				if err := os.Remove(journalRunPath(dir, pass, run)); err != nil {
					return 0, 0, err
				}
			}
			outputs++
		}
		pass++
		count = outputs
	}
	return pass, count, nil
}

// Each private run contains frames of revision, key length, value length,
// key bytes and value bytes. Readers retain only one head key per file.
func writeJournalRun(ctx context.Context, path string, next nextJournalValue) (err error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	out := bufio.NewWriter(file)
	var header [16]byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		row, err := next()
		if err == io.EOF {
			return out.Flush()
		}
		if err != nil {
			return err
		}
		if row.Revision <= 0 || len(row.Key) == 0 || len(row.Key) > maxJournalKeyBytes ||
			len(row.Data) > maxJournalValueBytes {
			return errors.New("journal row exceeds run format bounds")
		}
		binary.BigEndian.PutUint64(header[:8], uint64(row.Revision))
		binary.BigEndian.PutUint32(header[8:12], uint32(len(row.Key)))
		binary.BigEndian.PutUint32(header[12:16], uint32(len(row.Data)))
		if _, err := out.Write(header[:]); err != nil {
			return err
		}
		if _, err := out.WriteString(row.Key); err != nil {
			return err
		}
		if _, err := out.Write(row.Data); err != nil {
			return err
		}
	}
}

type journalRunReader struct {
	file      *os.File
	input     *bufio.Reader
	head      authoritykv.Value
	valueSize uint32
}

func (r *journalRunReader) advance() error {
	var header [16]byte
	if _, err := io.ReadFull(r.input, header[:]); err != nil {
		r.head = authoritykv.Value{}
		if err == io.EOF {
			return nil
		}
		return err
	}
	revision := int64(binary.BigEndian.Uint64(header[:8]))
	keySize := binary.BigEndian.Uint32(header[8:12])
	r.valueSize = binary.BigEndian.Uint32(header[12:16])
	if revision <= 0 || keySize == 0 || keySize > maxJournalKeyBytes || r.valueSize > maxJournalValueBytes {
		return errors.New("invalid journal run frame")
	}
	key := make([]byte, keySize)
	if err := readJournalRunBytes(r.input, key); err != nil {
		return err
	}
	r.head = authoritykv.Value{Revision: revision, Key: string(key)}
	return nil
}

func readJournalRunBytes(reader io.Reader, dst []byte) error {
	_, err := io.ReadFull(reader, dst)
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

type journalRunMerge []*journalRunReader

func openJournalMerge(dir string, pass, first, end int) (journalRunMerge, error) {
	merge := make(journalRunMerge, 0, end-first)
	for run := first; run < end; run++ {
		file, err := os.Open(journalRunPath(dir, pass, run))
		if err != nil {
			return nil, errors.Join(err, merge.close())
		}
		reader := &journalRunReader{file: file, input: bufio.NewReader(file)}
		merge = append(merge, reader)
		if err := reader.advance(); err != nil {
			return nil, errors.Join(err, merge.close())
		}
	}
	return merge, nil
}

func (m journalRunMerge) next() (authoritykv.Value, error) {
	var first *journalRunReader
	for _, reader := range m {
		if reader.head.Revision != 0 && (first == nil || journalOrder(reader.head, first.head) < 0) {
			first = reader
		}
	}
	if first == nil {
		return authoritykv.Value{}, io.EOF
	}
	value := first.head
	value.Data = make([]byte, first.valueSize)
	if err := readJournalRunBytes(first.input, value.Data); err != nil {
		return authoritykv.Value{}, err
	}
	if err := first.advance(); err != nil {
		return authoritykv.Value{}, err
	}
	return value, nil
}

func (m journalRunMerge) close() error {
	var err error
	for _, reader := range m {
		err = errors.Join(err, reader.file.Close())
	}
	return err
}
