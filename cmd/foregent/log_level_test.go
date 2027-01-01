package main

import (
	"bytes"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestResolveLogLevel(t *testing.T) {
	makeEnv := func(v string) func(string) string {
		return func(k string) string {
			if k == "FOREGENT_LOG_LEVEL" {
				return v
			}
			return ""
		}
	}

	t.Run("valid levels and precedence", func(t *testing.T) {
		cases := []struct {
			name    string
			flagVal string
			flagSet bool
			envVal  string
			want    slog.Level
		}{
			{name: "default when unset", want: slog.LevelInfo},
			{name: "default when env whitespace", envVal: "   \t\n", want: slog.LevelInfo},
			{name: "flag debug lowercase", flagVal: "debug", flagSet: true, want: slog.LevelDebug},
			{name: "flag info uppercase", flagVal: "INFO", flagSet: true, want: slog.LevelInfo},
			{name: "flag warn mixed case", flagVal: "WaRn", flagSet: true, want: slog.LevelWarn},
			{name: "flag error with whitespace", flagVal: " error ", flagSet: true, want: slog.LevelError},
			{name: "env debug", envVal: "debug", want: slog.LevelDebug},
			{name: "env info", envVal: "INFO", want: slog.LevelInfo},
			{name: "env warn", envVal: " Warn ", want: slog.LevelWarn},
			{name: "env error", envVal: "ERROR", want: slog.LevelError},
			{name: "flag overrides valid env", flagVal: "warn", flagSet: true, envVal: "debug", want: slog.LevelWarn},
			{name: "flag overrides invalid env", flagVal: "debug", flagSet: true, envVal: "not-a-level", want: slog.LevelDebug},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := resolveLogLevel(tc.flagVal, tc.flagSet, makeEnv(tc.envVal))
				if err != nil {
					t.Fatalf("resolveLogLevel: unexpected error %v", err)
				}
				if got != tc.want {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			})
		}
	})

	t.Run("invalid values", func(t *testing.T) {
		cases := []struct {
			name    string
			flagVal string
			flagSet bool
			envVal  string
			wantErr string
		}{
			{name: "invalid flag", flagVal: "trace", flagSet: true, wantErr: "--log-level"},
			{name: "flag warning rejected", flagVal: "warning", flagSet: true, wantErr: "--log-level"},
			{name: "flag offset rejected", flagVal: "info+1", flagSet: true, wantErr: "--log-level"},
			{name: "empty explicit flag rejected", flagVal: "", flagSet: true, envVal: "debug", wantErr: "--log-level"},
			{name: "whitespace explicit flag rejected", flagVal: "   ", flagSet: true, envVal: "debug", wantErr: "--log-level"},
			{name: "invalid env", envVal: "verbose", wantErr: "FOREGENT_LOG_LEVEL"},
			{name: "env warning rejected", envVal: "WARNING", wantErr: "FOREGENT_LOG_LEVEL"},
			{name: "env offset rejected", envVal: "debug-1", wantErr: "FOREGENT_LOG_LEVEL"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := resolveLogLevel(tc.flagVal, tc.flagSet, makeEnv(tc.envVal))
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %q, want substring %q", err.Error(), tc.wantErr)
				}
			})
		}
	})
}

func TestParseCoordinatorFlags(t *testing.T) {
	makeEnv := func(v string) func(string) string {
		return func(k string) string {
			if k == "FOREGENT_LOG_LEVEL" {
				return v
			}
			return ""
		}
	}

	t.Run("defaults", func(t *testing.T) {
		got, err := parseCoordinatorFlags([]string{"--config", "/etc/foregent/config.toml"}, io.Discard, makeEnv(""))
		if err != nil {
			t.Fatalf("parseCoordinatorFlags: %v", err)
		}
		if got.configPath != "/etc/foregent/config.toml" {
			t.Fatalf("configPath = %q, want /etc/foregent/config.toml", got.configPath)
		}
		if got.listenAddr != ":8080" {
			t.Fatalf("listenAddr = %q, want :8080", got.listenAddr)
		}
		if got.logLevel != slog.LevelInfo {
			t.Fatalf("logLevel = %v, want info", got.logLevel)
		}
	})

	t.Run("env fallback", func(t *testing.T) {
		got, err := parseCoordinatorFlags([]string{"--config", "cfg.toml"}, io.Discard, makeEnv("DEBUG"))
		if err != nil {
			t.Fatalf("parseCoordinatorFlags: %v", err)
		}
		if got.logLevel != slog.LevelDebug {
			t.Fatalf("logLevel = %v, want debug", got.logLevel)
		}
	})

	t.Run("flag overrides env", func(t *testing.T) {
		got, err := parseCoordinatorFlags([]string{"--config", "cfg.toml", "--listen", ":9090", "--log-level", "warn"}, io.Discard, makeEnv("debug"))
		if err != nil {
			t.Fatalf("parseCoordinatorFlags: %v", err)
		}
		if got.listenAddr != ":9090" {
			t.Fatalf("listenAddr = %q, want :9090", got.listenAddr)
		}
		if got.logLevel != slog.LevelWarn {
			t.Fatalf("logLevel = %v, want warn", got.logLevel)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name string
			args []string
			env  string
			want string
		}{
			{name: "missing config", args: nil, want: "--config is required"},
			{name: "invalid flag", args: []string{"--config", "cfg.toml", "--log-level", "bad"}, want: "--log-level"},
			{name: "empty explicit flag", args: []string{"--config", "cfg.toml", "--log-level", ""}, env: "debug", want: "--log-level"},
			{name: "invalid env", args: []string{"--config", "cfg.toml"}, env: "bad", want: "FOREGENT_LOG_LEVEL"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parseCoordinatorFlags(tc.args, io.Discard, makeEnv(tc.env))
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err = %v, want substring %q", err, tc.want)
				}
			})
		}
	})
}

func TestNewLoggerFiltersByLevel(t *testing.T) {
	var debugBuf bytes.Buffer
	debugLogger := newLogger(&debugBuf, slog.LevelDebug)
	debugLogger.Debug("visible debug")
	if !strings.Contains(debugBuf.String(), "visible debug") {
		t.Fatalf("expected debug log at LevelDebug, got %q", debugBuf.String())
	}

	var infoBuf bytes.Buffer
	infoLogger := newLogger(&infoBuf, slog.LevelInfo)
	infoLogger.Debug("hidden debug")
	infoLogger.Info("visible info")
	if strings.Contains(infoBuf.String(), "hidden debug") {
		t.Fatalf("expected debug log suppressed at LevelInfo, got %q", infoBuf.String())
	}
	if !strings.Contains(infoBuf.String(), "visible info") {
		t.Fatalf("expected info log at LevelInfo, got %q", infoBuf.String())
	}
}
