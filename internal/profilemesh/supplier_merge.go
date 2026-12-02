package profilemesh

import (
	"context"
	"slices"

	"distributed_world_engine/engine/entity"
	"distributed_world_engine/engine/foundation"
	"distributed_world_engine/protocol/mesh"
)

type supplierRow struct {
	view  entity.View
	epoch foundation.Epoch
}

// packSupplierRows drops the page and replica wrappers after each supplier
// completes. Only the projection data and its precedence survive to merge.
func packSupplierRows(changes []mesh.ReplicaChange) []supplierRow {
	if len(changes) == 0 {
		return nil
	}
	rows := make([]supplierRow, len(changes))
	for i, change := range changes {
		rows[i] = supplierRow{view: change.Replica.View, epoch: change.Replica.Epoch}
	}
	return rows
}

// mergeSupplierRows consumes the verified, sorted runs. The tree stores one
// winning input per subtree as a one-based supplier index. It retains no
// per-row keys and bounds selection work by log2(MaxStickyAssignments).
func mergeSupplierRows(ctx context.Context, runs [][]supplierRow) ([]entity.View, error) {
	return mergeSupplierRuns(ctx, runs, true)
}

func mergeSupplierRuns(ctx context.Context, runs [][]supplierRow, consume bool) ([]entity.View, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var tree [2 * mesh.MaxStickyAssignments]uint8
	leaves := 1
	for leaves < len(runs) {
		leaves *= 2
	}
	inputRows := 0
	for i, run := range runs {
		if len(run) == 0 {
			continue
		}
		tree[leaves+i] = uint8(i + 1)
		inputRows += len(run)
	}
	if inputRows == 0 {
		return nil, nil
	}
	pick := func(left, right uint8) uint8 {
		switch {
		case left == 0:
			return right
		case right == 0, runs[left-1][0].view.ID <= runs[right-1][0].view.ID:
			return left
		default:
			return right
		}
	}
	for i := leaves - 1; i > 0; i-- {
		tree[i] = pick(tree[2*i], tree[2*i+1])
	}
	views := make([]entity.View, 0, inputRows)
	var last foundation.EntityID
	var epoch foundation.Epoch
	for consumed := 0; tree[1] != 0; consumed++ {
		if consumed%2048 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		i := int(tree[1]) - 1
		row := runs[i][0]
		if consume {
			runs[i][0] = supplierRow{}
		}
		runs[i] = runs[i][1:]
		if row.view.ID != last {
			views = append(views, row.view)
			last, epoch = row.view.ID, row.epoch
		} else if row.epoch > epoch || (row.epoch == epoch && row.view.Version > views[len(views)-1].Version) {
			views[len(views)-1], epoch = row.view, row.epoch
		}
		// Leaf order is manifest order, so an exactly equal row always
		// keeps the earlier supplier.
		next := leaves + i
		if len(runs[i]) == 0 {
			runs[i] = nil
			tree[next] = 0
		}
		for next /= 2; next > 0; next /= 2 {
			tree[next] = pick(tree[2*next], tree[2*next+1])
		}
	}
	// The input count is an upper bound. Release a substantially oversized
	// backing array if cross-supplier overlap consumed much of that reserve.
	if cap(views)-len(views) > len(views)/8 {
		views = slices.Clone(views)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return views, nil
}
