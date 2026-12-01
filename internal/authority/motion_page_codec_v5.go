package authority

import "math"

const (
	motionPageReplayV5   = 5
	maxReplayMotionSteps = 128
)

func (entry compactMotionEntry) validReplay() bool {
	return entry.steps > 0 && entry.steps <= maxReplayMotionSteps && entry.validMotionFields() &&
		math.Float64bits(entry.position.X) == 0 && math.Float64bits(entry.position.Y) == 0
}

func replayMotionBitmapBytes(rows int) int {
	return (rows + 7) / 8
}

// encodeRelativeMotionPage retains every relative row, even if V5 is larger
// than an absolute representation. An all-absolute page retains V3/V2 bytes.
// Savings are measured against a fully absolute V2 page with the same IDs
// and versions. A V5 page that grows reports zero savings.
func (page compactMotionPage) encodeRelativeMotionPage(width int) ([]byte, uint64, error) {
	return page.encodeMotionPageColumns(width, true)
}

// decodeRelativeMotionPage reads V5 and the V3/V2 encodings admitted by the
// replay format. It leaves each relative position at positive zero.
func decodeRelativeMotionPage(raw []byte, width int) (compactMotionPage, error) {
	return decodeMotionPageColumns(raw, width, true)
}
