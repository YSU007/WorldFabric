package authority

import "encoding/binary"

const motionPagePackedV4 = 4

// Narrow deltas fit in the accumulator alongside an incomplete word.
const maxMotionPackedColumnBits = 24

type motionPackedColumn struct {
	width     int
	remaining []byte
	pending   uint64
	used      int
}

func motionPackedBytes(count, width int) int {
	return (count*width + 7) / 8
}

func (c *motionPackedColumn) write(value uint64) {
	c.pending |= value << c.used
	c.used += c.width
	if c.used >= 32 {
		binary.LittleEndian.PutUint32(c.remaining, uint32(c.pending))
		c.remaining = c.remaining[4:]
		c.pending >>= 32
		c.used -= 32
	}
}

func (c *motionPackedColumn) finish() {
	for i := range c.remaining {
		c.remaining[i] = byte(c.pending)
		c.pending >>= 8
	}
}

func (c *motionPackedColumn) read() uint64 {
	if c.used < c.width && len(c.remaining) >= 4 {
		c.pending |= uint64(binary.LittleEndian.Uint32(c.remaining)) << c.used
		c.remaining = c.remaining[4:]
		c.used += 32
	}
	for c.used < c.width {
		c.pending |= uint64(c.remaining[0]) << c.used
		c.remaining = c.remaining[1:]
		c.used += 8
	}
	value := c.pending & ((1 << c.width) - 1)
	c.pending >>= c.width
	c.used -= c.width
	return value
}
