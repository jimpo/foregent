package main

import (
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestParseWorkerFlags(t *testing.T) {
	noEnv := func(string) string { return "" }

	t.Run("defaults", func(t *testing.T) {
		opts, logLevel, err := parseWorkerFlags([]string{"--coordinator", "wss://coord.example.com/ws/worker"}, io.Discard, noEnv)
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
		if logLevel != slog.LevelInfo {
			t.Fatalf("logLevel = %v, want info", logLevel)
		}
	})

	t.Run("custom values and none CLI", func(t *testing.T) {
		opts, logLevel, err := parseWorkerFlags([]string{
			"--coordinator", "wss://coord.example.com/ws/worker",
			"--summary-interval", "45s",
			"--summary-cli", "none",
			"--summary-model", "sonnet",
			"--log-level", "DEBUG",
		}, io.Discard, noEnv)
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
		if logLevel != slog.LevelDebug {
			t.Fatalf("logLevel = %v, want debug", logLevel)
		}
	})

	t.Run("log level env fallback and flag precedence", func(t *testing.T) {
		envDebug := func(k string) string {
			if k == "FOREGENT_LOG_LEVEL" {
				return "debug"
			}
			return ""
		}
		_, logLevel, err := parseWorkerFlags([]string{"--coordinator", "wss://c/ws"}, io.Discard, envDebug)
		if err != nil {
			t.Fatalf("env fallback: %v", err)
		}
		if logLevel != slog.LevelDebug {
			t.Fatalf("logLevel = %v, want debug", logLevel)
		}

		_, logLevel, err = parseWorkerFlags([]string{"--coordinator", "wss://c/ws", "--log-level", "error"}, io.Discard, envDebug)
		if err != nil {
			t.Fatalf("flag override: %v", err)
		}
		if logLevel != slog.LevelError {
			t.Fatalf("logLevel = %v, want error", logLevel)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			env  string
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
			{
				name: "invalid log level flag",
				args: []string{"--coordinator", "wss://c/ws", "--log-level", "verbose"},
				want: "--log-level",
			},
			{
				name: "empty log level flag overrides valid env",
				args: []string{"--coordinator", "wss://c/ws", "--log-level", ""},
				env:  "debug",
				want: "--log-level",
			},
			{
				name: "invalid log level env",
				args: []string{"--coordinator", "wss://c/ws"},
				env:  "warning",
				want: "FOREGENT_LOG_LEVEL",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				getenv := func(k string) string {
					if k == "FOREGENT_LOG_LEVEL" {
						return tc.env
					}
					return ""
				}
				_, _, err := parseWorkerFlags(tc.args, io.Discard, getenv)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want substring %q", err, tc.want)
				}
			})
		}
	})
}
