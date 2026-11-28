package authority

import (
	"context"
	"errors"
	"testing"

	"distributed_world_engine/internal/authoritykv"
	"distributed_world_engine/protocol/mesh"
)

func TestStickyResizePinsSeparatePlacementModes(t *testing.T) {
	ctx := context.Background()
	for _, standby := range []bool{false, true} {
		name := "geometry"
		var roster []mesh.Standby
		if standby {
			name = "geometry-with-standby"
			roster = []mesh.Standby{{Node: "spare", Cell: "west"}}
		}
		t.Run(name, func(t *testing.T) {
			kv := authoritykv.NewMemory()
			topology := stickyBoundaryShape()
			const namespace = "new-resize-mode"
			store, err := OpenStickyResizeTopology(ctx, kv, namespace, topology, roster)
			if err != nil {
				t.Fatal(err)
			}
			live, err := store.topologyAt(ctx)
			if err != nil || !live.stickyResize || !live.stickyGeometry || live.stickyGeometryStandby != standby {
				t.Fatalf("wrong resize topology record: %+v, %v", live, err)
			}
			reopened, err := OpenStickyResizeTopology(ctx, kv, namespace, topology, roster)
			if err != nil || reopened.placementWriteFence != store.placementWriteFence {
				t.Fatalf("same resize writer could not reopen: %v", err)
			}
			openLegacy := func(namespace string) (*Store, error) {
				if standby {
					return OpenStickyGeometryTopologyWithStandbys(ctx, kv, namespace, topology, roster)
				}
				return OpenStickyGeometryTopology(ctx, kv, namespace, topology)
			}
			if _, err := openLegacy(namespace); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("legacy geometry writer acquired resize mode: %v", err)
			}
			const legacy = "existing-sticky-geometry"
			if _, err := openLegacy(legacy); err != nil {
				t.Fatal(err)
			}
			if _, err := OpenStickyResizeTopology(ctx, kv, legacy, topology, roster); !errors.Is(err, ErrPlacementMode) {
				t.Fatalf("existing geometry namespace was upgraded in place: %v", err)
			}
			request := mesh.NodeAddRequest{Node: "child", Cell: "child", Zone: "test-zone"}
			if _, err := reopened.AddNode(ctx, request); err != nil {
				t.Fatalf("resize writer could not reserve the child: %v", err)
			}
			reader, err := New(kv, namespace)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := reader.NodeAdmission(ctx, request.Node); err != nil || got.NodeAddRequest != request || got.Retired {
				t.Fatalf("bootstrap reader could not resolve child: %+v, %v", got, err)
			}
		})
	}
}
