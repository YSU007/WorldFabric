package authority

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"math"
	"strings"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

const (
	compactVelocityReceiptMagic     = "DVR\x01"
	compactVelocityReceiptFixed     = len(compactVelocityReceiptMagic) + 1 + 6*8 + 2*sha256.Size + 4
	compactVelocityReceiptOwnerMax  = 256
	compactVelocityReceiptPrefixMax = 256 - sha256.Size*2
)

var (
	errCompactVelocityReceipt = errors.New("invalid compact velocity receipt")
	compactVelocityReceiptCRC = crc32.MakeTable(crc32.Castagnoli)
)

// A V1 value stores magic, prefix length, entity, operation suffix hash,
// command digest, epoch, version, view version, X, Y, operation prefix,
// owner bytes, and a CRC32C over the payload and full KV key. The integer
// and Float64 bit patterns are little-endian.
// Owner length follows from the fixed overhead. The KV revision is assigned
// at commit and is never part of the encoded payload.
func encodeCompactVelocityReceipt(key string, entry JournalEntry) ([]byte, bool) {
	effect := entry.Effect
	if key == "" || entry.Outcome != Applied || entry.Revision != 0 ||
		!validCompactVelocityReceiptMetadata(entry) || effect == nil ||
		effect.Target != entry.Entity || effect.Kind != entity.SetVelocity || !effect.Vector.Valid() ||
		effect.Key != "" || effect.Component.Public || effect.Component.Data != nil ||
		effect.ExpectedVersion != 0 || effect.ExpectedViewVersion != 0 {
		return nil, false
	}
	prefix, operation, ok := compactVelocityOperationParts(entry.ID)
	if !ok {
		return nil, false
	}
	digest, ok := compactVelocityHash(entry.Digest)
	if !ok {
		return nil, false
	}
	data := make([]byte, 0, compactVelocityReceiptFixed+len(prefix)+len(entry.Owner))
	data = append(data, compactVelocityReceiptMagic...)
	data = append(data, byte(len(prefix)))
	data = binary.LittleEndian.AppendUint64(data, uint64(entry.Entity))
	data = append(data, operation[:]...)
	data = append(data, digest[:]...)
	data = binary.LittleEndian.AppendUint64(data, uint64(entry.Epoch))
	data = binary.LittleEndian.AppendUint64(data, uint64(entry.Version))
	data = binary.LittleEndian.AppendUint64(data, uint64(entry.ViewVersion))
	data = binary.LittleEndian.AppendUint64(data, math.Float64bits(effect.Vector.X))
	data = binary.LittleEndian.AppendUint64(data, math.Float64bits(effect.Vector.Y))
	data = append(data, prefix...)
	data = append(data, string(entry.Owner)...)
	return binary.LittleEndian.AppendUint32(data, compactVelocityChecksum(key, data)), true
}

// decodeCompactVelocityReceipt requires a canonical key and identity already
// resolved by the caller. It rechecks the returned key and the separately
// stored entity and operation IDs before using the receipt as evidence.
func decodeCompactVelocityReceipt(value authoritykv.Value, key string, id foundation.EntityID, commandID string) (JournalEntry, error) {
	data := value.Data
	if key == "" || value.Key != key || value.Revision < 1 || value.LeaseID != 0 ||
		len(data) <= compactVelocityReceiptFixed ||
		!bytes.HasPrefix(data, []byte(compactVelocityReceiptMagic)) {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	prefixLen := int(data[len(compactVelocityReceiptMagic)])
	if prefixLen == 0 || prefixLen > compactVelocityReceiptPrefixMax || len(data) <= compactVelocityReceiptFixed+prefixLen ||
		len(data) > compactVelocityReceiptFixed+prefixLen+compactVelocityReceiptOwnerMax {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	body, checksum := data[:len(data)-4], data[len(data)-4:]
	if compactVelocityChecksum(key, body) != binary.LittleEndian.Uint32(checksum) {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	fields := body[len(compactVelocityReceiptMagic)+1:]
	encodedID := foundation.EntityID(binary.LittleEndian.Uint64(fields))
	prefix, operation, ok := compactVelocityOperationParts(commandID)
	if !ok || encodedID != id || len(prefix) != prefixLen || !bytes.Equal(fields[8:8+sha256.Size], operation[:]) {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	fields = fields[8+sha256.Size:]
	digest := fields[:sha256.Size]
	fields = fields[sha256.Size:]
	if string(fields[40:40+prefixLen]) != prefix {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	entry := JournalEntry{
		Entity: encodedID, ID: commandID, Outcome: Applied, Revision: value.Revision,
		Epoch:       foundation.Epoch(binary.LittleEndian.Uint64(fields[0:])),
		Version:     foundation.Version(binary.LittleEndian.Uint64(fields[8:])),
		ViewVersion: foundation.Version(binary.LittleEndian.Uint64(fields[16:])),
		Owner:       foundation.NodeID(fields[40+prefixLen:]),
	}
	vector := foundation.Vec2{
		X: math.Float64frombits(binary.LittleEndian.Uint64(fields[24:])),
		Y: math.Float64frombits(binary.LittleEndian.Uint64(fields[32:])),
	}
	if !validCompactVelocityReceiptMetadata(entry) || !vector.Valid() {
		return JournalEntry{}, errCompactVelocityReceipt
	}
	entry.Digest = hex.EncodeToString(digest)
	entry.Effect = &entity.Command{Target: encodedID, Kind: entity.SetVelocity, Vector: vector}
	return entry, nil
}

func validCompactVelocityReceiptMetadata(entry JournalEntry) bool {
	return entry.Entity != 0 && entry.Epoch != 0 && entry.ViewVersion != 0 && entry.ViewVersion <= entry.Version &&
		validName(string(entry.Owner))
}

func compactVelocityOperationParts(commandID string) (string, [sha256.Size]byte, bool) {
	prefixLen := len(commandID) - sha256.Size*2
	if prefixLen <= 0 || !validName(commandID) {
		return "", [sha256.Size]byte{}, false
	}
	hash, ok := compactVelocityHash(commandID[prefixLen:])
	return commandID[:prefixLen], hash, ok
}

func compactVelocityHash(encoded string) ([sha256.Size]byte, bool) {
	var hash [sha256.Size]byte
	if len(encoded) != hex.EncodedLen(len(hash)) || strings.ContainsAny(encoded, "ABCDEF") {
		return hash, false
	}
	_, err := hex.Decode(hash[:], []byte(encoded))
	return hash, err == nil
}

func compactVelocityChecksum(key string, body []byte) uint32 {
	crc := crc32.Checksum(body, compactVelocityReceiptCRC)
	return crc32.Update(crc, compactVelocityReceiptCRC, []byte(key))
}
