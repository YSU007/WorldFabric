package v1

import (
	"cmp"
	"slices"
	"sort"
)

const CriticalPathMethod = "non-overlapping-parent-chain-v1"

// TraceAnalysis estimates the longest wall-time coverage supported by retained
// parent spans. Overlapping children contribute at most one compatible chain.
type TraceAnalysis struct {
	Method            string   `json:"method"`
	RootSpanID        string   `json:"rootSpanId,omitempty"`
	RootDurationNS    int64    `json:"rootDurationNs,string"`
	CoveredDurationNS int64    `json:"coveredDurationNs,string"`
	Path              []string `json:"path"`
	Limitations       []string `json:"limitations"`
}

type spanBranch struct {
	span     TraceSpan
	children []*spanBranch
	selected []*spanBranch
	covered  int64
	visited  bool
}

func AnalyzeTrace(report TraceReport) TraceAnalysis {
	out := TraceAnalysis{Method: CriticalPathMethod, Path: []string{}, Limitations: []string{}}
	limitations := map[string]bool{}
	for _, source := range report.Sources {
		if source.Status != "collected" {
			limitations["source-unavailable"] = true
		}
		if source.Truncated || source.Dropped != 0 || source.Overwritten != 0 {
			limitations["capture-limited"] = true
		}
		if source.Expired {
			limitations["retention-expired"] = true
		}
	}
	if len(report.Spans) == 0 {
		limitations["no-retained-spans"] = true
	}
	index := make(map[string]*spanBranch, len(report.Spans))
	for _, span := range report.Spans {
		if span.ID == "" || index[span.ID] != nil || span.StartTimeNS <= 0 || span.EndTimeNS < span.StartTimeNS {
			limitations["invalid-span"] = true
			continue
		}
		index[span.ID] = &spanBranch{span: span}
	}

	roots := make([]*spanBranch, 0, len(index))
	for _, branch := range index {
		span := branch.span
		parent := index[span.ParentID]
		switch {
		case span.ParentID == "":
			roots = append(roots, branch)
		case parent == nil:
			limitations["missing-parent"] = true
			roots = append(roots, branch)
		case span.StartTimeNS < parent.span.StartTimeNS || span.EndTimeNS > parent.span.EndTimeNS:
			limitations["outside-parent"] = true
			if cmp.Or(span.SourceID, span.WorkerID) != cmp.Or(parent.span.SourceID, parent.span.WorkerID) {
				limitations["clock-skew-possible"] = true
			}
			roots = append(roots, branch)
		default:
			parent.children = append(parent.children, branch)
		}
	}
	if len(roots) > 1 {
		limitations["multiple-fragments"] = true
	}

	var best *spanBranch
	for _, root := range roots {
		analyzeBranch(root, limitations)
		if best == nil || root.covered > best.covered ||
			root.covered == best.covered && root.span.ID < best.span.ID {
			best = root
		}
	}
	for _, branch := range index {
		if !branch.visited {
			limitations["invalid-causality"] = true
		}
	}
	if best != nil {
		out.RootSpanID = best.span.ID
		out.RootDurationNS = best.span.EndTimeNS - best.span.StartTimeNS
		out.CoveredDurationNS = best.covered
		out.Path = appendPath(out.Path, best)
	}
	for reason := range limitations {
		out.Limitations = append(out.Limitations, reason)
	}
	slices.Sort(out.Limitations)
	return out
}

func analyzeBranch(branch *spanBranch, limitations map[string]bool) {
	branch.visited = true
	children := branch.children
	duration := branch.span.EndTimeNS - branch.span.StartTimeNS
	if len(children) == 0 {
		branch.covered = duration
		return
	}
	for _, child := range children {
		analyzeBranch(child, limitations)
	}

	// Reserve only the union of child intervals from the parent's own time.
	slices.SortFunc(children, func(a, b *spanBranch) int {
		return cmp.Or(cmp.Compare(a.span.StartTimeNS, b.span.StartTimeNS), cmp.Compare(a.span.ID, b.span.ID))
	})
	var union, end int64
	for _, child := range children {
		start, stop := child.span.StartTimeNS, child.span.EndTimeNS
		if start == stop {
			continue
		}
		if start < end {
			limitations["overlapping-children"] = true
		}
		union += max(0, stop-max(start, end))
		end = max(stop, end)
	}

	// Weighted interval scheduling bounds each branch by its wall time.
	slices.SortFunc(children, func(a, b *spanBranch) int {
		return cmp.Or(cmp.Compare(a.span.EndTimeNS, b.span.EndTimeNS),
			cmp.Compare(a.span.StartTimeNS, b.span.StartTimeNS), cmp.Compare(a.span.ID, b.span.ID))
	})
	best := make([]int64, len(children)+1)
	pick := make([]int, len(children)+1)
	for i, child := range children {
		before := sort.Search(i, func(j int) bool { return children[j].span.EndTimeNS > child.span.StartTimeNS })
		best[i+1] = best[i]
		pick[i+1] = -1
		if score := best[before] + child.covered; score > best[i+1] {
			best[i+1], pick[i+1] = score, before
		}
	}
	for i := len(children); i > 0; {
		if pick[i] < 0 {
			i--
		} else {
			branch.selected = append(branch.selected, children[i-1])
			i = pick[i]
		}
	}
	slices.Reverse(branch.selected)
	branch.covered = duration - union + best[len(children)]
}

func appendPath(path []string, branch *spanBranch) []string {
	path = append(path, branch.span.ID)
	for _, child := range branch.selected {
		path = appendPath(path, child)
	}
	return path
}
