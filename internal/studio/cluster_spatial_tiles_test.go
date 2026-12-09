package studio

import (
	"testing"

	v1 "distributed_world_engine/management/v1"
)

func TestCommittedTilesRejectForeignStorageAndEarlierRevision(t *testing.T) {
	var cluster Cluster
	if !cluster.acceptCommittedTileSource(v1.SpatialTilePage{StorageCluster: 22, Revision: 17}, "west") {
		t.Fatal("initial committed sample did not pin its storage lineage")
	}
	if cluster.acceptCommittedTileSource(v1.SpatialTilePage{StorageCluster: 11, Revision: 99}, "east") {
		t.Fatal("an unrelated storage cluster replaced the active sample")
	}
	if cluster.acceptCommittedTileSource(v1.SpatialTilePage{StorageCluster: 22, Revision: 16}, "east") {
		t.Fatal("a delayed sample replaced a higher committed revision")
	}
	if cluster.committedSample.worker != "west" || cluster.committedSample.revision != 17 || cluster.committedSample.cluster != 22 {
		t.Fatalf("rejecting an invalid candidate modified the active source: %+v", cluster.committedSample)
	}
	if !cluster.acceptCommittedTileSource(v1.SpatialTilePage{StorageCluster: 22, Revision: 17}, "east") {
		t.Fatal("the backup could not take over at the same committed revision")
	}
}
