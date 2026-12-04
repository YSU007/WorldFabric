package authority

import (
	"sync/atomic"
	"time"
)

type storageTiming struct {
	completed atomic.Uint64
	failed    atomic.Uint64
	elapsedNS atomic.Uint64
	latestNS  atomic.Uint64
}

type StorageTiming struct {
	Completed uint64
	Failed    uint64
	ElapsedNS uint64
	LatestNS  uint64
}

func (s *Store) EnableStorageTiming() {
	if s.storageTiming.Load() == nil {
		s.storageTiming.CompareAndSwap(nil, new(storageTiming))
	}
}

func (s *Store) StorageTiming() (StorageTiming, bool) {
	if s == nil {
		return StorageTiming{}, false
	}
	timing := s.storageTiming.Load()
	if timing == nil {
		return StorageTiming{}, false
	}
	latest := timing.latestNS.Load()
	return StorageTiming{
		Completed: timing.completed.Load(), Failed: timing.failed.Load(),
		ElapsedNS: timing.elapsedNS.Load(), LatestNS: latest,
	}, true
}

func (t *storageTiming) observe(duration time.Duration, err error) {
	t.elapsedNS.Add(uint64(duration))
	t.latestNS.Store(uint64(duration))
	if err != nil {
		t.failed.Add(1)
	}
	t.completed.Add(1)
}
