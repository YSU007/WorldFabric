package distributed_test

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"distributed_world_engine/internal/authority"
	"distributed_world_engine/internal/authoritykv"
)

func TestWorldctlInspectsHistoricalMigration(t *testing.T) {
	c := startAuthorityCluster(t)
	start := c.spawn(c.west, "migration-history", -8)
	c.awaitCommand(c.west, moveRequest("first-crossing", start.Entity, 8))
	kv, err := authoritykv.NewEtcd([]string{c.store}, c.client)
	if err != nil {
		t.Fatal(err)
	}
	s, err := authority.New(kv, authority.Namespace(c.config.World, c.config.Space))
	if err != nil {
		t.Fatal(err)
	}
	first, err := s.Get(c.ctx, start.Entity)
	if err != nil || first.Migration == nil || first.Authority.Node != "east" {
		t.Fatalf("first migration %+v %v", first, err)
	}
	c.awaitCommand(c.east, moveRequest("second-crossing", start.Entity, -8))
	latest, err := s.Get(c.ctx, start.Entity)
	if err != nil || latest.Migration == nil || latest.Migration.ID == first.Migration.ID || latest.Authority.Node != "west" {
		t.Fatalf("second migration %+v %v", latest, err)
	}
	cmd := exec.CommandContext(c.ctx, "go", "run", "./cmd/worldctl", "inspect-migration",
		"-world", string(c.config.World), "-space", string(c.config.Space), "-store", c.store,
		"-entity", strconv.FormatUint(uint64(start.Entity), 10), "-migration", first.Migration.ID)
	cmd.Dir, err = filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("inspect migration: %v\n%s", err, raw)
	}
	var observed authority.MigrationStatus
	if err := json.Unmarshal(raw, &observed); err != nil {
		t.Fatalf("parse inspect migration: %v\n%s", err, raw)
	}
	meta := observed.Metadata
	if observed.Entity != start.Entity || observed.ID != first.Migration.ID || observed.Evidence != "terminal_stamp" ||
		observed.Revision <= 0 || observed.Revision > first.Revision || meta == nil ||
		meta.Stage != authority.Committed || meta.Source.Node != "west" || meta.Target.Node != "east" ||
		meta.SourceEpoch != start.Epoch || meta.TargetEpoch != first.Authority.Epoch || meta.DestinationVersion != first.State.Version ||
		bytes.Contains(raw, []byte(first.Fencing)) || bytes.Contains(raw, []byte(first.Migration.SourceFencing)) {
		t.Fatalf("historical result does not match the first transition: %s", raw)
	}
}
