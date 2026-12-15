package main

import (
	"flag"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/aura-studio/redimos/v2/internal/server"
)

func parseTestFlags(t *testing.T, args ...string) appConfig {
	t.Helper()
	oldCommandLine, oldArgs := flag.CommandLine, os.Args
	flags := flag.NewFlagSet("redimos", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	flag.CommandLine = flags
	os.Args = append([]string{"redimos"}, args...)
	t.Cleanup(func() {
		flag.CommandLine = oldCommandLine
		os.Args = oldArgs
	})
	return parseFlags()
}

func TestPipelineFlagDefaultsAndParsing(t *testing.T) {
	cfg := parseTestFlags(t)
	if cfg.pipelineWindow != server.DefaultPipelineWindow || cfg.pipelineShards != server.DefaultPipelineShards {
		t.Fatalf("defaults = window %d, shards %d; want %d, %d", cfg.pipelineWindow, cfg.pipelineShards, server.DefaultPipelineWindow, server.DefaultPipelineShards)
	}
	if err := validateConfig(cfg); err != nil {
		t.Fatalf("default config: %v", err)
	}

	t.Run("explicit values", func(t *testing.T) {
		cfg := parseTestFlags(t, "-pipeline-window=32", "-pipeline-shards=8")
		if cfg.pipelineWindow != 32 || cfg.pipelineShards != 8 {
			t.Fatalf("parsed window %d, shards %d; want 32, 8", cfg.pipelineWindow, cfg.pipelineShards)
		}
	})
}

func TestValidatePipelineConfig(t *testing.T) {
	valid := parseTestFlags(t)
	for _, tc := range []struct {
		name   string
		window int
		shards int
	}{
		{"both disabled", 0, 0},
		{"window disabled", 0, 16},
		{"shards disabled", 256, 0},
		{"minimum enabled", 1, 1},
		{"maximum", server.MaxPipelineWindow, server.MaxPipelineShards},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.pipelineWindow, cfg.pipelineShards = tc.window, tc.shards
			if err := validateConfig(cfg); err != nil {
				t.Fatalf("validateConfig: %v", err)
			}
		})
	}

	for _, tc := range []struct {
		name   string
		window int
		shards int
		want   string
	}{
		{"negative window", -1, 16, "-pipeline-window must be in [0,65536], got -1"},
		{"negative shards", 256, -1, "-pipeline-shards must be in [0,1024], got -1"},
		{"window above maximum", server.MaxPipelineWindow + 1, 16, "-pipeline-window must be in [0,65536], got 65537"},
		{"shards above maximum", 256, server.MaxPipelineShards + 1, "-pipeline-shards must be in [0,1024], got 1025"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.pipelineWindow, cfg.pipelineShards = tc.window, tc.shards
			err := validateConfig(cfg)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want text %q", err, tc.want)
			}
		})
	}
}
