package authority

import (
	"context"
	"errors"
	"slices"
	"time"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

const (
	maxConfirmedWorkPages = (authoritykv.MaxReadBatch - 4) / 2
	maxConfirmedPageRows  = 8192
	confirmedWorkPageAge  = time.Second
)

// A confirmed page owns immutable overlay rows. Its guard is supplied by
// each new sample, just like the member, topology, placement and stamp.
type confirmedWorkPage struct {
	value         motionPageValue
	bytes         int
	retainedSlots int
}

type confirmedWorkPages struct {
	actor            mesh.Identity
	cluster          uint64
	member, topology int64
	revision         int64
	rows             int
	pages            map[string]confirmedWorkPage
	until            time.Time
}

// A writer assembles this snapshot privately until its guarded writes finish.
type confirmedWorkPageWriter struct {
	index   *WorkIndex
	sample  int64
	staged  confirmedWorkPages
	invalid bool
}

// EnableConfirmedMotionPageReuse configures the Worker cache before its
// first sample. Backends unable to prove both reads and writes stay on the
// uncached path.
func (w *WorkIndex) EnableConfirmedMotionPageReuse() {
	store := w.store
	if store.motionPages == nil || !store.motionPages.wireV2 || !store.stickyMotionRosterStamp {
		return
	}
	_, hints := store.motionPages.raw.(compactBaseHintReader)
	_, scoped := store.motionPages.revisions.(authoritykv.ClusterRevisionStore)
	w.confirmMotionPages = hints && scoped
}

func (p *confirmedWorkPageWriter) remember(key string, value motionPageValue, revision int64, size int) {
	if revision <= p.sample || p.invalid {
		return
	}
	pages := &p.staged
	if pages.pages == nil {
		pages.pages = make(map[string]confirmedWorkPage)
	}
	if previous, exists := pages.pages[key]; exists {
		pages.rows -= previous.retainedSlots
		delete(pages.pages, key)
	}
	retained := cap(value.page.rows)
	if len(pages.pages) >= maxConfirmedWorkPages || retained > maxConfirmedPageRows-pages.rows {
		return
	}
	value.check.Revision = revision
	value.baseGuard = authoritykv.Check{}
	// The guarded writer copies a page before mutating it, including when
	// continuing an acknowledged tail. Readers keep this same immutable page.
	value.page.rows = slices.Clip(value.page.rows)
	pages.pages[key] = confirmedWorkPage{value: value, bytes: size, retainedSlots: retained}
	pages.rows += retained
	pages.revision = max(pages.revision, revision)
}

// PublishConfirmedMotionPages closes a writer's page cache at the end of a
// successful motion pass. Publication carries no authority to read or write.
func (w *MotionWriter) PublishConfirmedMotionPages() {
	if w == nil || w.confirmedPages == nil {
		return
	}
	w.compactMu.Lock()
	defer w.compactMu.Unlock()
	p := w.confirmedPages
	if p.invalid {
		return
	}
	// Detach the map from the writer before readers can see it.
	next := p.staged
	p.invalid = true
	p.staged.pages = nil
	if len(next.pages) == 0 || p.index.stickyLineage.err() != nil {
		return
	}
	next.until = time.Now().Add(confirmedWorkPageAge)
	for {
		old := p.index.confirmedPages.Load()
		if old != nil && (old.cluster != next.cluster || old.revision >= next.revision) {
			return
		}
		if p.index.confirmedPages.CompareAndSwap(old, &next) {
			return
		}
	}
}

// readRosterMotionPages keeps the existing linearizable read. Only physical
// page bodies can be filtered and only against their exact confirmed MOD.
func (w *WorkIndex) readRosterMotionPages(ctx context.Context, backend authoritykv.IdentifiedStore,
	actor mesh.Identity, base *eventWorkMarkers, keys []string,
) (authoritykv.IdentifiedSnapshot, map[string]confirmedWorkPage, error) {
	cached := w.confirmedPages.Load()
	hinted, supported := backend.(compactBaseHintReader)
	if !supported || cached == nil || cached.actor != actor || cached.cluster != base.clusterID ||
		len(keys) <= 4 || !time.Now().Before(cached.until) {
		exact, err := w.readStickyExactSnapshot(ctx, backend, keys, base.revision)
		return exact, nil, err
	}
	hints := make([]authoritykv.ExactRevisionHint, len(keys))
	var hintCount int
	for i, key := range keys {
		hints[i].Key = key
		// Roster reads always append page/guard pairs after the controls.
		if i >= 4 && i%2 == 0 {
			if page, found := cached.pages[key]; found {
				hints[i].Revision = page.value.check.Revision
				hintCount++
			}
		}
	}
	if hintCount == 0 {
		exact, err := w.readStickyExactSnapshot(ctx, backend, keys, base.revision)
		return exact, nil, err
	}
	if err := w.stickyLineage.err(); err != nil {
		return authoritykv.IdentifiedSnapshot{}, nil, err
	}
	minimum := max(base.revision, cached.revision)
	snapshot, err := hinted.GetManyWithRevisionHints(ctx, hints)
	if errors.Is(err, authoritykv.ErrReadLimit) || errors.Is(err, authoritykv.ErrTransactionLimit) || errors.Is(err, authoritykv.ErrSnapshotCompacted) {
		exact, err := w.readStickyExactSnapshot(ctx, backend, keys, minimum)
		return exact, nil, err
	}
	if errors.Is(err, authoritykv.ErrClusterChanged) {
		err = w.stickyLineage.reject()
	}
	if err != nil {
		return authoritykv.IdentifiedSnapshot{}, nil, err
	}
	if err := w.stickyLineage.check(snapshot.ClusterID); err != nil {
		return authoritykv.IdentifiedSnapshot{}, nil, err
	}
	if snapshot.ClusterID != base.clusterID {
		return authoritykv.IdentifiedSnapshot{}, nil, w.stickyLineage.reject()
	}
	if snapshot.Revision < minimum {
		return authoritykv.IdentifiedSnapshot{}, nil, ErrWorkIndexSchema
	}
	exact := authoritykv.IdentifiedSnapshot{Values: snapshot.Rows, Revision: snapshot.Revision, ClusterID: snapshot.ClusterID}
	if len(snapshot.Unchanged) == 0 {
		return exact, nil, nil
	}
	var member, topology, stamp int64
	for _, row := range snapshot.Rows {
		switch row.Key {
		case keys[0]:
			member = row.Revision
		case keys[1]:
			topology = row.Revision
		case keys[3]:
			stamp = row.Revision
		}
	}
	// A stamp miss can hand its exact range results to the marker Watch.
	// Supply complete page bodies to that fallback, too.
	if member != cached.member || topology != cached.topology || stamp <= 0 || stamp > base.revision {
		exact, err := w.readStickyExactSnapshot(ctx, backend, keys, snapshot.Revision)
		return exact, nil, err
	}
	proved := make(map[string]confirmedWorkPage, len(snapshot.Unchanged))
	pos := 0
	for _, match := range snapshot.Unchanged {
		for pos < len(hints) && hints[pos].Key != match.Key {
			pos++
		}
		if !snapshot.UsedHints || pos == len(hints) || match.Revision <= 0 || match.Revision != hints[pos].Revision {
			return authoritykv.IdentifiedSnapshot{}, nil, ErrWorkIndexSchema
		}
		proved[match.Key] = cached.pages[match.Key]
		pos++
	}
	return exact, proved, nil
}
