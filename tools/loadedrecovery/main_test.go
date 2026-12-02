package main

import (
	"context"
	"io"
	"strings"
	"testing"
)

func TestNumericLoopbackEndpoints(t *testing.T) {
	for _, test := range []struct {
		endpoint string
		want     bool
	}{
		{"http://127.0.0.1:1234", true},
		{"https://[::1]:1234/", true},
		{"http://localhost:1234", false},
		{"http://192.0.2.1:1234", false},
		{"http://127.0.0.1", false},
		{"http://127.0.0.1:0", false},
		{"http://127.0.0.1:65536", false},
		{"http://tester@127.0.0.1:1234", false},
		{"http://[::1%25lo]:1234", false},
		{"http://127.0.0.1:1234/extra", false},
		{"http://127.0.0.1:1234?extra", false},
	} {
		t.Run(test.endpoint, func(t *testing.T) {
			if got := allLoopback([]string{"http://127.0.0.1:1234", test.endpoint}); got != test.want {
				t.Fatalf("allLoopback = %t, want %t", got, test.want)
			}
		})
	}
}

func TestAfterHandshake(t *testing.T) {
	for _, test := range []struct {
		name string
		wire string
		want bool
	}{
		{"valid", "after\n", true},
		{"no newline", "after", false},
		{"unexpected command", "before\n", false},
		{"oversized command", strings.Repeat("after", 40) + "\n", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := waitAfter(context.Background(), strings.NewReader(test.wire)); (err == nil) != test.want {
				t.Fatalf("waitAfter unexpected result: %v", err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	if err := waitAfter(ctx, reader); err == nil {
		t.Fatal("blocked fixture handshake ignored cancellation")
	}
}

func TestFaultConfirmationTimeoutIsBounded(t *testing.T) {
	for _, timeout := range []string{"0s", "-1s", "10m1ns"} {
		args := []string{"-mesh", "unused", "-entity", "1", "-source", "west", "-successor", "standby", "-handshake-timeout", timeout}
		err := run(context.Background(), args, strings.NewReader(""), io.Discard)
		if err == nil || err.Error() != "invalid fault confirmation timeout" {
			t.Errorf("handshake timeout %s returned %v", timeout, err)
		}
	}
}
