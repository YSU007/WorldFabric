package meshnode

import "io"

type velocityInputPart uint8

const (
	velocityInputLockWait velocityInputPart = iota
	velocityInputStore
	velocityInputPublish
	velocityInputPartCount
)

func (c *loadCounters) writeVelocityInputMetrics(out io.Writer) {
	const name = "dwe_world_velocity_input_duration_seconds"
	io.WriteString(out, "# HELP "+name+" Durable velocity command time spent acquiring the entity and motion locks, accessing authority storage, and publishing acknowledged non-replays.\n# TYPE "+name+" histogram\n")
	writeDurationHistogram(out, name, "part", "lock_wait", &c.velocityInput[velocityInputLockWait])
	writeDurationHistogram(out, name, "part", "authority_store", &c.velocityInput[velocityInputStore])
	writeDurationHistogram(out, name, "part", "publish", &c.velocityInput[velocityInputPublish])
}
