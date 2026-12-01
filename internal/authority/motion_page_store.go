package authority

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
)

// motionPageStore presents logical record values to the authority Store.
// Physical bases use a separate key family. Each CAS on a logical record
// compares the raw base and its associated motion page.
type motionPageStore struct {
	raw             authoritykv.ScopedStore
	revisions       authoritykv.RevisionStore
	recordPrefix    string
	basePrefix      string
	pagePrefix      string
	baseGuardPrefix string
	wireV2          bool
	pageWidth       int
	losslessPages   bool
	relativeBounds  *foundation.Bounds
	relativeReplay  *relativeMotionMemo
	losslessV3Pages atomic.Uint64
	losslessV2Pages atomic.Uint64
	losslessBytes   atomic.Uint64
	losslessSaved   atomic.Uint64
	relativeV5Pages atomic.Uint64
	relativeRows    atomic.Uint64

	extendedVelocityLimit bool
}

func newMotionPageStore(kv authoritykv.Store, prefix string) (*motionPageStore, error) {
	raw, scoped := kv.(authoritykv.ScopedStore)
	revisions, writable := kv.(authoritykv.RevisionStore)
	if !scoped || !writable {
		return nil, ErrPlacementSnapshot
	}
	return &motionPageStore{
		raw: raw, revisions: revisions, recordPrefix: prefix + "records/",
		basePrefix: prefix + "motion-records/v1/", pagePrefix: prefix + "motion-pages/v1/", pageWidth: motionPageWidth,
	}, nil
}

func (s *motionPageStore) encodePage(page compactMotionPage) ([]byte, error) {
	if s.losslessPages {
		encode := page.encodeExperimentalMotionPage
		if s.relativeBounds != nil {
			encode = page.encodeRelativeMotionPage
		}
		raw, saved, err := encode(s.pageWidth)
		if err != nil {
			return nil, err
		}
		s.losslessBytes.Add(uint64(len(raw)))
		switch binary.BigEndian.Uint32(raw) {
		case motionPageReplayV5:
			s.relativeV5Pages.Add(1)
			var relativeRows uint64
			for i := range page.rows {
				if page.rows[i].steps != 0 {
					relativeRows++
				}
			}
			s.relativeRows.Add(relativeRows)
		case experimentalMotionPageV3:
			s.losslessV3Pages.Add(1)
		case motionPageVersionV2:
			s.losslessV2Pages.Add(1)
		default:
			return nil, ErrMotionRecord
		}
		s.losslessSaved.Add(saved)
		return raw, nil
	}
	if s.wireV2 {
		return page.encodeV2Width(s.pageWidth)
	}
	return page.encode()
}

func (s *motionPageStore) physicalRecordKey(key string) string {
	return s.basePrefix + key[len(s.recordPrefix):]
}

// pageGroup returns the immutable physical cohort for a nonzero entity ID.
func (s *motionPageStore) pageGroup(id foundation.EntityID) uint64 {
	return (uint64(id) - 1) / uint64(s.pageWidth)
}

func (s *motionPageStore) pageKey(node foundation.NodeID, id foundation.EntityID) string {
	return s.pagePrefix + part(string(node)) + "/" + strconv.FormatUint(s.pageGroup(id), 16)
}

func (s *motionPageStore) readBase(key string, raw authoritykv.Value) (Record, error) {
	base, err := decodeRecord(raw)
	if err != nil {
		return Record{}, err
	}
	if key != s.recordPrefix+idPart(base.Authority.Entity) || !validName(string(base.Authority.Node)) || raw.LeaseID != 0 {
		return Record{}, ErrMotionRecord
	}
	return base, nil
}

type motionPageValue struct {
	page      compactMotionPage
	check     authoritykv.Check
	baseGuard authoritykv.Check
}

type motionRecordValue struct {
	base      authoritykv.Check
	page      motionPageValue
	effective Record
}

type motionPageSnapshot struct {
	values  []authoritykv.Value
	records map[string]motionRecordValue
	pages   map[string]motionPageValue
}

var errMotionPageLocationChanged = errors.New("authority changed motion page groups during lookup")

// readMany discovers page keys, then acquires them with all original keys in
// one exact snapshot. A discovered key is a selector and grants no read proof.
func (s *motionPageStore) readMany(ctx context.Context, keys []string, read readWorkBatch) (motionPageSnapshot, error) {
	addresses, hasRecords, err := s.recordAddresses(keys)
	if err != nil {
		return motionPageSnapshot{}, err
	}
	if !hasRecords {
		rows, err := read(ctx, keys)
		return motionPageSnapshot{values: rows}, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return motionPageSnapshot{}, err
		}
		first, err := read(ctx, addresses)
		if err != nil {
			return motionPageSnapshot{}, err
		}
		pages := make(map[string]foundation.EntityID)
		for _, row := range first {
			if !strings.HasPrefix(row.Key, s.basePrefix) {
				continue
			}
			logical := s.recordPrefix + row.Key[len(s.basePrefix):]
			base, err := s.readBase(logical, row)
			if err != nil {
				return motionPageSnapshot{}, err
			}
			pages[s.pageKey(base.Authority.Node, base.Authority.Entity)] = base.Authority.Entity
		}
		values := first
		if len(pages) != 0 {
			values, err = s.readPagesAndKeys(ctx, addresses, pages, read)
			if err != nil {
				return motionPageSnapshot{}, err
			}
		}
		result, err := s.projectSnapshot(keys, addresses, pages, values)
		if !errors.Is(err, errMotionPageLocationChanged) {
			return result, err
		}
	}
}

func (s *motionPageStore) recordAddresses(keys []string) ([]string, bool, error) {
	if len(keys) == 0 || len(keys) > authoritykv.MaxReadBatch {
		return nil, false, authoritykv.ErrInvalid
	}
	addresses := make([]string, len(keys))
	unique := make(map[string]struct{}, len(keys))
	hasRecords := false
	for i, key := range keys {
		address := key
		if id, found := strings.CutPrefix(key, s.recordPrefix); found {
			entity, err := strconv.ParseUint(id, 16, 64)
			if entity == 0 || err != nil || id != idPart(foundation.EntityID(entity)) {
				return nil, false, authoritykv.ErrInvalid
			}
			address = s.physicalRecordKey(key)
			hasRecords = true
		}
		if _, duplicate := unique[address]; duplicate || key == "" {
			return nil, false, authoritykv.ErrInvalid
		}
		addresses[i] = address
		unique[address] = struct{}{}
	}
	return addresses, hasRecords, nil
}

func (s *motionPageStore) readPagesAndKeys(ctx context.Context, addresses []string, pages map[string]foundation.EntityID, read readWorkBatch) ([]authoritykv.Value, error) {
	if len(addresses)+len(pages) > authoritykv.MaxReadBatch {
		return nil, authoritykv.ErrReadLimit
	}
	keys := make([]string, 0, len(addresses)+len(pages))
	keys = append(keys, addresses...)
	for key := range pages {
		keys = append(keys, key)
	}
	return read(ctx, keys)
}

func (s *motionPageStore) projectSnapshot(keys, addresses []string, pages map[string]foundation.EntityID,
	values []authoritykv.Value,
) (motionPageSnapshot, error) {
	return s.projectSnapshotWithBases(keys, addresses, pages, values, nil)
}

func (s *motionPageStore) projectSnapshotWithBases(keys, addresses []string, pages map[string]foundation.EntityID,
	values []authoritykv.Value, visit func(Record, int),
) (motionPageSnapshot, error) {
	raw := make(map[string]authoritykv.Value, len(values))
	for _, value := range values {
		raw[value.Key] = value
	}
	result := motionPageSnapshot{
		values: make([]authoritykv.Value, 0, len(keys)), records: make(map[string]motionRecordValue),
		pages: make(map[string]motionPageValue, len(pages)),
	}
	for key, id := range pages {
		page, err := s.decodePageValue(key, raw[key], id)
		if err != nil {
			return motionPageSnapshot{}, err
		}
		result.pages[key] = page
	}
	for i, key := range keys {
		value := raw[addresses[i]]
		if value.Key == "" {
			continue
		}
		if key != addresses[i] {
			base, err := s.readBase(key, value)
			if err != nil {
				return motionPageSnapshot{}, err
			}
			pageKey := s.pageKey(base.Authority.Node, base.Authority.Entity)
			page, proved := result.pages[pageKey]
			if !proved {
				return motionPageSnapshot{}, errMotionPageLocationChanged
			}
			effective, err := s.applyPage(base, page)
			if err != nil {
				return motionPageSnapshot{}, err
			}
			if visit != nil {
				visit(base, len(value.Key)+len(value.Data))
			}
			record := motionRecordValue{
				base: authoritykv.Check{Key: addresses[i], Revision: value.Revision}, page: page, effective: effective,
			}
			value.Key = key
			result.records[key] = record
		}
		result.values = append(result.values, value)
	}
	return result, nil
}

func (s *motionPageStore) decodePageValue(key string, raw authoritykv.Value, id foundation.EntityID) (motionPageValue, error) {
	page := motionPageValue{check: authoritykv.Check{Key: key, Revision: raw.Revision}}
	if raw.Key == "" {
		return page, nil
	}
	if raw.Revision <= 0 || raw.LeaseID != 0 || raw.Key != key {
		return motionPageValue{}, ErrMotionRecord
	}
	decode := decodeCompactMotionPageWidth
	if s.relativeBounds != nil {
		decode = decodeRelativeMotionPage
	} else if s.losslessPages {
		decode = decodeExperimentalMotionPage
	}
	decoded, err := decode(raw.Data, s.pageWidth)
	if err != nil {
		return motionPageValue{}, err
	}
	for _, entry := range decoded.rows {
		if s.pageGroup(id) != s.pageGroup(entry.id) || entry.baseRevision >= raw.Revision {
			return motionPageValue{}, ErrMotionRecord
		}
	}
	page.page = decoded
	return page, nil
}

func (s *motionPageStore) applyPage(base Record, page motionPageValue) (Record, error) {
	entry, present := page.page.lookup(base.Authority.Entity)
	if !present {
		return base, nil
	}
	if entry.steps == 0 {
		return mergeCompactMotion(base, entry, page.check.Revision)
	}
	if s.relativeBounds == nil || !entry.validReplay() {
		return Record{}, ErrMotionRecord
	}
	// The legacy merge owns the revision, incarnation and version checks.
	// Its placeholder position is private to this call until replay succeeds.
	absolute := entry
	absolute.steps = 0
	effective, err := mergeCompactMotion(base, absolute, page.check.Revision)
	if err != nil || base.Revision != entry.baseRevision {
		return effective, err
	}
	return s.materializeRelativeMotion(base, effective, entry)
}

func virtualMotionValue(key string, value authoritykv.Value, effective Record) (authoritykv.Value, error) {
	if effective.Revision != value.Revision {
		var err error
		value.Data, err = json.Marshal(effective)
		if err != nil {
			return authoritykv.Value{}, err
		}
	}
	value.Key, value.Revision = key, effective.Revision
	return value, nil
}

func (s *motionPageStore) Get(ctx context.Context, key string) (authoritykv.Value, bool, error) {
	if !strings.HasPrefix(key, s.recordPrefix) {
		return s.raw.Get(ctx, key)
	}
	rows, err := s.GetMany(ctx, []string{key})
	if err != nil || len(rows) == 0 {
		return authoritykv.Value{}, false, err
	}
	return rows[0], true, nil
}

func (s *motionPageStore) GetMany(ctx context.Context, keys []string) ([]authoritykv.Value, error) {
	snapshot, err := s.readMany(ctx, keys, s.raw.GetMany)
	if err != nil {
		return nil, err
	}
	return snapshot.logicalValues()
}

// readWorkRows uses the scope index as a page-address hint. A transfer may
// leave a marker on a Worker that does not own the physical row yet.
func (s *motionPageStore) readWorkRows(ctx context.Context, node foundation.NodeID, keys []string,
	records map[string]motionRecordValue, read readWorkBatch, collect *compactGuardBases,
) ([]authoritykv.Value, error) {
	addresses, exists, err := s.recordAddresses(keys)
	if err != nil {
		return nil, err
	}
	if !exists {
		return read(ctx, keys)
	}
	pages := make(map[string]foundation.EntityID)
	for i, key := range keys {
		if key == addresses[i] {
			continue
		}
		id, _ := strconv.ParseUint(key[len(s.recordPrefix):], 16, 64) // Already checked by recordAddresses.
		entity := foundation.EntityID(id)
		pages[s.pageKey(node, entity)] = entity
	}
	rows, err := s.readWorkPageSnapshot(ctx, node, addresses, pages, read)
	if err != nil {
		return nil, err
	}
	var guards map[string]int64
	if s.baseGuardPrefix != "" {
		guards = s.workBaseGuardRevisions(rows, len(pages))
	}
	var visit func(Record, int)
	if collect != nil {
		visit = func(base Record, size int) {
			collect.remember(base, size, guards[s.baseGuardKey(node, base.Authority.Entity)])
		}
	}
	snapshot, err := s.projectSnapshotWithBases(keys, addresses, pages, rows, visit)
	if errors.Is(err, errMotionPageLocationChanged) {
		snapshot, err = s.readMany(ctx, keys, read)
	} else if err == nil && len(guards) != 0 {
		s.attachWorkBaseGuards(node, &snapshot, guards)
	}
	if err != nil {
		return nil, err
	}
	// The WorkIndex consumes the typed results and retains raw lengths for
	// the stationary cache. Logical rows here never leave this read path.
	for _, row := range snapshot.values {
		if record, found := snapshot.records[row.Key]; found {
			records[row.Key] = record
		}
	}
	return snapshot.values, nil
}

func (p motionPageSnapshot) logicalValues() ([]authoritykv.Value, error) {
	for i, value := range p.values {
		if record, found := p.records[value.Key]; found {
			var err error
			p.values[i], err = virtualMotionValue(value.Key, value, record.effective)
			if err != nil {
				return nil, err
			}
		}
	}
	return p.values, nil
}

func (s *motionPageStore) List(ctx context.Context, prefix string) ([]authoritykv.Value, error) {
	rows, _, err := s.ListRevision(ctx, prefix)
	return rows, err
}

func (s *motionPageStore) ListRevision(ctx context.Context, prefix string) ([]authoritykv.Value, int64, error) {
	if !strings.HasPrefix(prefix, s.recordPrefix) {
		return s.raw.ListRevision(ctx, prefix)
	}
	basePrefix := s.physicalRecordKey(prefix)
	bases, pages, revision, err := s.listMotionSnapshot(ctx, basePrefix)
	if err != nil {
		return nil, 0, err
	}
	rawPages := make(map[string]authoritykv.Value, len(pages))
	for _, page := range pages {
		rawPages[page.Key] = page
	}
	err = s.projectMotionBases(bases, func(key string) (authoritykv.Value, error) {
		return rawPages[key], nil
	})
	if err != nil {
		return nil, 0, err
	}
	return bases, revision, nil
}

func (s *motionPageStore) projectMotionBases(bases []authoritykv.Value, rawPage func(string) (authoritykv.Value, error)) error {
	decoded := make(map[string]motionPageValue)
	for i, row := range bases {
		if !strings.HasPrefix(row.Key, s.basePrefix) {
			return ErrPlacementSnapshot
		}
		key := s.recordPrefix + row.Key[len(s.basePrefix):]
		base, err := s.readBase(key, row)
		if err != nil {
			return err
		}
		pageKey := s.pageKey(base.Authority.Node, base.Authority.Entity)
		page, found := decoded[pageKey]
		if !found {
			raw, err := rawPage(pageKey)
			if err != nil {
				return err
			}
			page, err = s.decodePageValue(pageKey, raw, base.Authority.Entity)
			if err != nil {
				return err
			}
			decoded[pageKey] = page
		}
		effective, err := s.applyPage(base, page)
		if err != nil {
			return err
		}
		bases[i], err = virtualMotionValue(key, row, effective)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *motionPageStore) listMotionSnapshot(ctx context.Context, basePrefix string) ([]authoritykv.Value, []authoritykv.Value, int64, error) {
	if pager, ok := s.raw.(authoritykv.SnapshotPager); ok {
		for {
			bases, revision, identity, err := readMotionPrefix(ctx, pager, basePrefix, 0, 0)
			var pages []authoritykv.Value
			if err == nil && len(bases) != 0 {
				pages, _, _, err = readMotionPrefix(ctx, pager, s.pagePrefix, revision, identity)
			}
			if !errors.Is(err, authoritykv.ErrSnapshotCompacted) {
				return bases, pages, revision, err
			}
		}
	}
	// The in-process backend has revisioned current snapshots. Choose a
	// pair taken at the same revision to avoid composing a fractured view.
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		bases, revision, err := s.raw.ListRevision(ctx, basePrefix)
		if err != nil || len(bases) == 0 {
			return bases, nil, revision, err
		}
		pages, other, err := s.raw.ListRevision(ctx, s.pagePrefix)
		if err != nil || revision == other {
			return bases, pages, revision, err
		}
	}
}

func readMotionPrefix(ctx context.Context, pager authoritykv.SnapshotPager, prefix string,
	revision int64, identity uint64,
) ([]authoritykv.Value, int64, uint64, error) {
	var rows []authoritykv.Value
	after := ""
	for {
		page, err := pager.ReadSnapshotPage(ctx, prefix, after, revision, authoritykv.MaxReadBatch)
		if err != nil {
			return nil, 0, 0, err
		}
		if identity != 0 && page.ClusterID != identity {
			return nil, 0, 0, authoritykv.ErrClusterChanged
		}
		if page.Revision <= 0 || (revision != 0 && page.Revision != revision) || (page.More && len(page.Values) == 0) {
			return nil, 0, 0, ErrPlacementSnapshot
		}
		for _, row := range page.Values {
			if !strings.HasPrefix(row.Key, prefix) || row.Key <= after || row.Revision <= 0 || row.Revision > page.Revision {
				return nil, 0, 0, ErrPlacementSnapshot
			}
			after = row.Key
		}
		revision, identity = page.Revision, page.ClusterID
		rows = append(rows, page.Values...)
		if !page.More {
			return rows, revision, identity, nil
		}
	}
}

func (s *motionPageStore) ReadPage(ctx context.Context, prefix, after string, limit int) ([]authoritykv.Value, bool, error) {
	if !strings.HasPrefix(prefix, s.recordPrefix) {
		return authoritykv.ReadPage(ctx, s.raw, prefix, after, limit)
	}
	if limit < 1 || (after != "" && !strings.HasPrefix(after, prefix)) {
		return nil, false, authoritykv.ErrInvalid
	}
	if pager, ok := s.raw.(authoritykv.SnapshotPager); ok {
		basePrefix := s.physicalRecordKey(prefix)
		baseCursor := ""
		if after != "" {
			baseCursor = s.physicalRecordKey(after)
		}
		for {
			page, err := pager.ReadSnapshotPage(ctx, basePrefix, baseCursor, 0, limit)
			if err != nil {
				return nil, false, err
			}
			err = s.projectMotionBases(page.Values, func(key string) (authoritykv.Value, error) {
				return readMotionPageAt(ctx, pager, key, page.Revision, page.ClusterID)
			})
			if errors.Is(err, authoritykv.ErrSnapshotCompacted) {
				continue
			}
			if err != nil {
				return nil, false, err
			}
			return page.Values, page.More, nil
		}
	}
	rows, err := s.List(ctx, prefix)
	if err != nil {
		return nil, false, err
	}
	start := sort.Search(len(rows), func(i int) bool { return rows[i].Key > after })
	rows = rows[start:]
	if len(rows) > limit {
		return rows[:limit], true, nil
	}
	return rows, false, nil
}

func readMotionPageAt(ctx context.Context, pager authoritykv.SnapshotPager, key string,
	revision int64, identity uint64,
) (authoritykv.Value, error) {
	page, err := pager.ReadSnapshotPage(ctx, key, "", revision, 1)
	if err != nil {
		return authoritykv.Value{}, err
	}
	if identity != 0 && page.ClusterID != identity {
		return authoritykv.Value{}, authoritykv.ErrClusterChanged
	}
	if revision <= 0 || page.Revision != revision {
		return authoritykv.Value{}, ErrPlacementSnapshot
	}
	if len(page.Values) == 1 && page.Values[0].Key == key {
		return page.Values[0], nil
	}
	// The snapshot pager is a prefix range. Longer group keys can share
	// this prefix. An exact key, if present, sorts before every extension.
	return authoritykv.Value{}, nil
}

func (s *motionPageStore) Transact(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, error) {
	physicalChecks, physicalWrites, valid, err := s.physicalTransaction(ctx, checks, writes, nil)
	if !valid || err != nil {
		return false, err
	}
	return s.raw.Transact(ctx, physicalChecks, physicalWrites)
}

func (s *motionPageStore) TransactRevision(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write) (bool, int64, error) {
	physicalChecks, physicalWrites, valid, err := s.physicalTransaction(ctx, checks, writes, nil)
	if !valid || err != nil {
		return false, 0, err
	}
	return s.revisions.TransactRevision(ctx, physicalChecks, physicalWrites)
}

func (s *motionPageStore) physicalTransaction(ctx context.Context, checks []authoritykv.Check, writes []authoritykv.Write,
	proof *motionRecordValue,
) ([]authoritykv.Check, []authoritykv.Write, bool, error) {
	var keys []string
	expected := make(map[string]int64)
	for _, check := range checks {
		if !strings.HasPrefix(check.Key, s.recordPrefix) {
			continue
		}
		old, duplicate := expected[check.Key]
		if duplicate && old != check.Revision {
			return nil, nil, false, nil
		}
		if !duplicate {
			keys = append(keys, check.Key)
			expected[check.Key] = check.Revision
		}
	}
	for _, write := range writes {
		if s.baseGuardPrefix != "" && (strings.HasPrefix(write.Key, s.basePrefix) || strings.HasPrefix(write.Key, s.baseGuardPrefix)) {
			return nil, nil, false, fmt.Errorf("%w: untranslated mutation bypasses compact base guards", authoritykv.ErrInvalid)
		}
		if strings.HasPrefix(write.Key, s.recordPrefix) {
			if _, compared := expected[write.Key]; !compared {
				return nil, nil, false, fmt.Errorf("%w: unguarded compact record write", authoritykv.ErrInvalid)
			}
		}
	}
	if len(keys) == 0 {
		return checks, writes, true, nil
	}
	var records map[string]motionRecordValue
	if proof != nil {
		if len(keys) != 1 || proof.base.Key != s.physicalRecordKey(keys[0]) ||
			proof.page.check.Key != s.pageKey(proof.effective.Authority.Node, proof.effective.Authority.Entity) {
			return nil, nil, false, ErrMotionRecord
		}
		records = map[string]motionRecordValue{keys[0]: *proof}
	} else {
		snapshot, err := s.readMany(ctx, keys, s.raw.GetMany)
		if err != nil {
			return nil, nil, false, err
		}
		records = snapshot.records
	}
	return s.translatePhysicalTransaction(checks, writes, records)
}

// translatePhysicalTransaction uses the canonical records from a single
// exact snapshot. Its callers construct and validate the logical writes.
func (s *motionPageStore) translatePhysicalTransaction(checks []authoritykv.Check, writes []authoritykv.Write,
	records map[string]motionRecordValue,
) ([]authoritykv.Check, []authoritykv.Write, bool, error) {
	guardedPages := make(map[string]struct{}, len(records))
	physical := make([]authoritykv.Check, 0, len(checks)+len(records))
	for _, check := range checks {
		if !strings.HasPrefix(check.Key, s.recordPrefix) {
			physical = append(physical, check)
			continue
		}
		current, found := records[check.Key]
		if current.effective.Revision != check.Revision {
			return nil, nil, false, nil
		}
		if !found {
			physical = append(physical, authoritykv.Check{Key: s.physicalRecordKey(check.Key)})
			continue
		}
		physical = append(physical, current.base)
		if check := current.page.check; check.Key != "" {
			if _, compared := guardedPages[check.Key]; !compared {
				physical = append(physical, check)
				guardedPages[check.Key] = struct{}{}
			}
		}
	}
	translated := append([]authoritykv.Write(nil), writes...)
	for i := range translated {
		if strings.HasPrefix(translated[i].Key, s.recordPrefix) {
			translated[i].Key = s.physicalRecordKey(translated[i].Key)
		}
	}
	if s.baseGuardPrefix != "" {
		var err error
		translated, err = s.appendBaseGuardWrites(translated, writes, records)
		if err != nil {
			return nil, nil, false, err
		}
	}
	return physical, translated, true, nil
}
