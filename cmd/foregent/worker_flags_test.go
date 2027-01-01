package main

import (
	"io"
	"strings"
	"testing"
	"time"
)

func TestParseWorkerFlags(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		opts, err := parseWorkerFlags([]string{"--coordinator", "wss://coord.example.com/ws/worker"}, io.Discard)
		if err != nil {
			t.Fatalf("parseWorkerFlags: %v", err)
		}
		if opts.Summary.Interval != 30*time.Second {
			t.Fatalf("Interval = %v, want 30s", opts.Summary.Interval)
		}
		if opts.Summary.CLI != "claude" {
			t.Fatalf("CLI = %q, want claude", opts.Summary.CLI)
		}
		if opts.Summary.Model != "haiku" {
			t.Fatalf("Model = %q, want haiku", opts.Summary.Model)
		}
	})

	t.Run("custom values and none CLI", func(t *testing.T) {
		opts, err := parseWorkerFlags([]string{
			"--coordinator", "wss://coord.example.com/ws/worker",
			"--summary-interval", "45s",
			"--summary-cli", "none",
			"--summary-model", "sonnet",
		}, io.Discard)
		if err != nil {
			t.Fatalf("parseWorkerFlags: %v", err)
		}
		if opts.Summary.Interval != 45*time.Second {
			t.Fatalf("Interval = %v, want 45s", opts.Summary.Interval)
		}
		if opts.Summary.CLI != "none" {
			t.Fatalf("CLI = %q, want none", opts.Summary.CLI)
		}
		if opts.Summary.Model != "sonnet" {
			t.Fatalf("Model = %q, want sonnet", opts.Summary.Model)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			want string
		}{
			{
				name: "zero interval",
				args: []string{"--coordinator", "wss://c/ws", "--summary-interval", "0"},
				want: "--summary-interval",
			},
			{
				name: "negative interval",
				args: []string{"--coordinator", "wss://c/ws", "--summary-interval", "-5s"},
				want: "--summary-interval",
			},
			{
				name: "invalid cli uppercase",
				args: []string{"--coordinator", "wss://c/ws", "--summary-cli", "CLAUDE"},
				want: "--summary-cli",
			},
			{
				name: "invalid cli codex",
				args: []string{"--coordinator", "wss://c/ws", "--summary-cli", "codex"},
				want: "--summary-cli",
			},
			{
				name: "invalid cli empty",
				args: []string{"--coordinator", "wss://c/ws", "--summary-cli", ""},
				want: "--summary-cli",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parseWorkerFlags(tc.args, io.Discard)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want substring %q", err, tc.want)
				}
			})
		}
	})
}
