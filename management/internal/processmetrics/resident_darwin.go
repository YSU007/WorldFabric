//go:build darwin && cgo

package processmetrics

/*
#include <libproc.h>
#include <stdint.h>
#include <unistd.h>

static uint64_t self_resident_bytes(void) {
	struct proc_taskinfo task;
	int bytes = proc_pidinfo(getpid(), PROC_PIDTASKINFO, 0, &task, sizeof(task));
	if (bytes != sizeof(task)) {
		return 0;
	}
	return task.pti_resident_size;
}
*/
import "C"

const residentSource = "os.libproc.taskinfo"

func residentBytes() (uint64, bool) {
	value := uint64(C.self_resident_bytes())
	return value, value != 0
}
