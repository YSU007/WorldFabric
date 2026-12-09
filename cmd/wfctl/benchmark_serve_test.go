package main

import (
	"bytes"
	"context"
	"testing"
)

func TestTenMillionFixtureRequiresExplicitStationaryHierarchy(t *testing.T) {
	for _, args := range [][]string{
		{"-entities", "10000000", "-movers", "0", "-spatial-tiles"},
		{"-entities", "10000000", "-movers", "0", "-allow-ten-million-entities"},
		{"-entities", "10000000", "-spatial-tiles", "-allow-ten-million-entities"},
		{"-entities", "1000000", "-movers", "0", "-spatial-tiles", "-allow-ten-million-entities"},
		{"-entities", "10000000", "-movers", "0", "-spatial-tiles", "-allow-million-entities", "-allow-ten-million-entities"},
	} {
		var stdout, stderr bytes.Buffer
		if status := serveBenchmark(context.Background(), args, &stdout, &stderr); status != 2 || stdout.Len() != 0 {
			t.Errorf("unbounded fixture admitted: args=%v status=%d stdout=%q stderr=%q", args, status, stdout.String(), stderr.String())
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var stdout, stderr bytes.Buffer
	valid := []string{"-entities", "10000000", "-movers", "0", "-spatial-tiles", "-allow-ten-million-entities"}
	if status := serveBenchmark(ctx, valid, &stdout, &stderr); status != 130 || stdout.Len() != 0 {
		t.Fatalf("explicit fixture should reach Runtime initialization and honor cancellation: status=%d stdout=%q stderr=%q",
			status, stdout.String(), stderr.String())
	}
}
