package authority

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"

	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func (s *motionPageStore) enableBaseGuards(namespacePrefix string) {
	s.baseGuardPrefix = namespacePrefix + "motion-base-guards/v1/"
}

func (s *motionPageStore) enableWidePages(namespacePrefix string) {
	s.wireV2 = true
	s.pageWidth = WideMotionPageWidth
	s.pagePrefix = namespacePrefix + "motion-pages/v2-512/"
	s.baseGuardPrefix = namespacePrefix + "motion-base-guards/v2-512/"
}

func (s *motionPageStore) enableLosslessPages(namespacePrefix string) {
	s.enableWidePages(namespacePrefix)
	s.losslessPages = true
	s.pagePrefix = namespacePrefix + "motion-pages/v3-512/"
	s.baseGuardPrefix = namespacePrefix + "motion-base-guards/v3-512/"
}

func (s *motionPageStore) enableRelativePages(namespacePrefix string, bounds foundation.Bounds) {
	s.enableLosslessPages(namespacePrefix)
	s.relativeReplay = &relativeMotionMemo{bounds: bounds}
	s.relativeBounds = &s.relativeReplay.bounds
	s.pagePrefix = namespacePrefix + "motion-pages/v5-512/"
	s.baseGuardPrefix = namespacePrefix + "motion-base-guards/v5-512/"
}

// LosslessMotionPageMetrics records successful encodings and relative reads
// on this Store. Encodings include pages for transactions later rejected.
type LosslessMotionPageMetrics struct {
	V3Pages, V2FallbackPages                 uint64
	EncodedBytes, SavedBytes                 uint64
	RelativePages, RelativeRows              uint64
	ReplayRows, ReplayHits, ReplayIterations uint64
}

func (s *Store) LosslessMotionPageMetrics() LosslessMotionPageMetrics {
	pages := s.motionPages
	if pages == nil || !pages.losslessPages {
		return LosslessMotionPageMetrics{}
	}
	replay := pages.relativeReplay.stats()
	return LosslessMotionPageMetrics{
		V3Pages: pages.losslessV3Pages.Load(), V2FallbackPages: pages.losslessV2Pages.Load(),
		EncodedBytes: pages.losslessBytes.Load(), SavedBytes: pages.losslessSaved.Load(),
		RelativePages: pages.relativeV5Pages.Load(), RelativeRows: pages.relativeRows.Load(),
		ReplayRows: replay.rows, ReplayHits: replay.hits, ReplayIterations: replay.iterations,
	}
}

func (s *motionPageStore) baseGuardKey(node foundation.NodeID, id foundation.EntityID) string {
	return s.baseGuardPrefix + part(string(node)) + "/" + strconv.FormatUint(s.pageGroup(id), 16)
}

// Base mutations advance every affected owner cohort in the same transaction
// as the record. Changing owners invalidates samples on both sides.
func (s *motionPageStore) appendBaseGuardWrites(translated, logical []authoritykv.Write, records map[string]motionRecordValue) ([]authoritykv.Write, error) {
	guarded := make(map[string]struct{})
	appendGuard := func(node foundation.NodeID, id foundation.EntityID) {
		key := s.baseGuardKey(node, id)
		if _, done := guarded[key]; !done {
			translated = append(translated, authoritykv.Write{Key: key, Data: []byte{1}})
			guarded[key] = struct{}{}
		}
	}
	for _, write := range logical {
		if !strings.HasPrefix(write.Key, s.recordPrefix) {
			continue
		}
		old := records[write.Key].effective.Authority
		if old.Entity != 0 {
			appendGuard(old.Node, old.Entity)
		}
		if write.Delete {
			continue
		}
		var owner struct {
			Authority mesh.Authority `json:"authority"`
		}
		if json.Unmarshal(write.Data, &owner) != nil || owner.Authority.Entity == 0 ||
			write.Key != s.recordPrefix+idPart(owner.Authority.Entity) || !validName(string(owner.Authority.Node)) {
			return nil, ErrMotionRecord
		}
		appendGuard(owner.Authority.Node, owner.Authority.Entity)
	}
	return translated, nil
}

func (s *motionPageStore) readWorkPageSnapshot(ctx context.Context, node foundation.NodeID, addresses []string,
	pages map[string]foundation.EntityID, read readWorkBatch,
) ([]authoritykv.Value, error) {
	if s.baseGuardPrefix == "" {
		return s.readPagesAndKeys(ctx, addresses, pages, read)
	}
	if len(addresses)+2*len(pages) > authoritykv.MaxReadBatch {
		return nil, authoritykv.ErrReadLimit
	}
	keys := make([]string, 0, len(addresses)+2*len(pages))
	keys = append(keys, addresses...)
	for key, id := range pages {
		keys = append(keys, key, s.baseGuardKey(node, id))
	}
	return read(ctx, keys)
}

func validWorkBaseGuard(row authoritykv.Value) bool {
	return row.Revision > 0 && row.LeaseID == 0 && len(row.Data) == 1 && row.Data[0] == 1
}

func (s *motionPageStore) workBaseGuardRevisions(rows []authoritykv.Value, pageCount int) map[string]int64 {
	guards := make(map[string]int64, pageCount)
	for _, row := range rows {
		if strings.HasPrefix(row.Key, s.baseGuardPrefix) && validWorkBaseGuard(row) {
			guards[row.Key] = row.Revision
		}
	}
	return guards
}

func (s *motionPageStore) attachWorkBaseGuards(node foundation.NodeID, snapshot *motionPageSnapshot, guards map[string]int64) {
	for key, record := range snapshot.records {
		guard := s.baseGuardKey(node, record.effective.Authority.Entity)
		if revision, found := guards[guard]; found && revision >= record.base.Revision {
			record.page.baseGuard = authoritykv.Check{Key: guard, Revision: revision}
			snapshot.records[key] = record
		}
	}
}
