package main

import (
	"testing"
)

func TestPipelineHTTPClient(t *testing.T) {
	for _, tc := range []struct {
		window int
		shards int
	}{
		{0, 0},
		{0, 16},
		{256, 0},
	} {
		if client := pipelineHTTPClient(tc.window, tc.shards); client != nil {
			t.Errorf("window=%d shards=%d: got a custom client, want nil", tc.window, tc.shards)
		}
	}

	transport := pipelineHTTPClient(256, 16).GetTransport()
	if transport.MaxIdleConns != 256 || transport.MaxIdleConnsPerHost != 256 {
		t.Fatalf("MaxIdleConns=%d MaxIdleConnsPerHost=%d, want 256, 256", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
}

func TestServerOptionsPipelineAssembly(t *testing.T) {
	shardKey := func(args [][]byte) ([]byte, bool) {
		return args[1], true
	}
	cfg := appConfig{
		addr:            "127.0.0.1:6380",
		maxCommandBytes: 4096,
		pipelineWindow:  32,
		pipelineShards:  8,
	}
	opts := cfg.serverOptions("instance-a", shardKey)
	if opts.Addr != cfg.addr || opts.InstID != "instance-a" || opts.MaxCommandBytes != cfg.maxCommandBytes {
		t.Fatalf("base options not preserved: %+v", opts)
	}
	if opts.PipelineWindow != 32 || opts.PipelineShards != 8 {
		t.Fatalf("pipeline options = %d, %d; want 32, 8", opts.PipelineWindow, opts.PipelineShards)
	}
	if opts.ShardKey == nil {
		t.Fatal("ShardKey is nil")
	}
	key, ok := opts.ShardKey([][]byte{[]byte("GET"), []byte("key")})
	if !ok || string(key) != "key" {
		t.Fatalf("ShardKey = %q, %v; want key, true", key, ok)
	}
}
