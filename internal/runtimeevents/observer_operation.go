package runtimeevents

import (
	"crypto/rand"
	"encoding/hex"
)

// NewObserverOperationID identifies one configuration attempt. It has no effect
// on access, receipts, or write deduplication. An entropy error omits the ID
// and leaves the runtime operation independent of the diagnostic sink.
func NewObserverOperationID() string {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return ""
	}
	return "observer-" + hex.EncodeToString(random[:])
}
