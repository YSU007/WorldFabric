package authority

import (
	"bytes"
	"compress/flate"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"io"
	"sync"
)

// The compact format is confined to the isolated authority benchmark. New
// namespaces still write JSON unless the test deliberately enables the codec.
const (
	compactRecordMagic       = "\x1fDW"
	compactRecordVersion     = 1
	compactRecordHeaderBytes = len(compactRecordMagic) + 1 + 4 + 4
	minCompactRecordSavings  = 32
	maxCompactRecordDecoded  = 16 << 10
)

var (
	errInvalidCompactRecord = errors.New("invalid compact authority record")
	compactRecordWriters    = sync.Pool{New: func() any {
		writer, err := flate.NewWriter(io.Discard, flate.BestSpeed)
		if err != nil {
			panic(err)
		}
		return writer
	}}
	compactRecordReaders = sync.Pool{New: func() any {
		decoder := new(compactRecordReader)
		decoder.reader = flate.NewReader(&decoder.source)
		decoder.reset = decoder.reader.(flate.Resetter)
		return decoder
	}}
)

type compactRecordReader struct {
	source bytes.Reader
	reader io.ReadCloser
	reset  flate.Resetter
}

func (s *Store) encodeCompactEligibleRecord(record Record) ([]byte, error) {
	raw, err := json.Marshal(record)
	if err != nil {
		return nil, err
	}
	return s.compactRecordBytes(record, raw), nil
}

func (s *Store) compactRecordBytes(record Record, raw []byte) []byte {
	if !s.compactRecords || record.Migration == nil || len(raw) > maxCompactRecordDecoded ||
		len(raw) <= compactRecordHeaderBytes+minCompactRecordSavings {
		return raw
	}
	var header [compactRecordHeaderBytes]byte
	copy(header[:], compactRecordMagic)
	header[len(compactRecordMagic)] = compactRecordVersion
	binary.BigEndian.PutUint32(header[4:8], uint32(len(raw)))
	binary.BigEndian.PutUint32(header[8:12], crc32.ChecksumIEEE(raw))
	var out bytes.Buffer
	out.Write(header[:])
	writer := compactRecordWriters.Get().(*flate.Writer)
	writer.Reset(&out)
	// bytes.Buffer cannot return write or close errors.
	_, _ = writer.Write(raw)
	_ = writer.Close()
	writer.Reset(io.Discard)
	compactRecordWriters.Put(writer)
	if out.Len() > len(raw)-minCompactRecordSavings {
		return raw
	}
	return out.Bytes()
}

func decodeCompactRecordBytes(stored []byte) ([]byte, error) {
	if !bytes.HasPrefix(stored, []byte(compactRecordMagic)) {
		return stored, nil
	}
	if len(stored) <= compactRecordHeaderBytes || stored[len(compactRecordMagic)] != compactRecordVersion ||
		len(stored) > maxCompactRecordDecoded-minCompactRecordSavings {
		return nil, errInvalidCompactRecord
	}
	length := binary.BigEndian.Uint32(stored[4:8])
	if length > maxCompactRecordDecoded || int(length)-len(stored) < minCompactRecordSavings {
		return nil, errInvalidCompactRecord
	}
	decoder := compactRecordReaders.Get().(*compactRecordReader)
	defer func() {
		decoder.source.Reset(nil)
		compactRecordReaders.Put(decoder)
	}()
	decoder.source.Reset(stored[compactRecordHeaderBytes:])
	if err := decoder.reset.Reset(&decoder.source, nil); err != nil {
		return nil, errInvalidCompactRecord
	}
	raw := make([]byte, int(length))
	_, err := io.ReadFull(decoder.reader, raw)
	var extra [1]byte
	end, eof := decoder.reader.Read(extra[:])
	closeErr := decoder.reader.Close()
	if err != nil || end != 0 || eof != io.EOF || closeErr != nil || decoder.source.Len() != 0 ||
		crc32.ChecksumIEEE(raw) != binary.BigEndian.Uint32(stored[8:12]) {
		return nil, errInvalidCompactRecord
	}
	return raw, nil
}
