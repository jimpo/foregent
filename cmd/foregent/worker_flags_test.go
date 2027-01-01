package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jimpo/foregent/internal/worker"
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

type capturedLogRecord struct {
	Level   slog.Level
	Message string
	Attrs   map[string]any
}

type captureHandler struct {
	minLevel slog.Level
	mu       *sync.Mutex
	records  *[]capturedLogRecord
	attrs    []slog.Attr
}

func newCaptureHandler(minLevel slog.Level) *captureHandler {
	return &captureHandler{
		minLevel: minLevel,
		mu:       &sync.Mutex{},
		records:  &[]capturedLogRecord{},
	}
}

func (h *captureHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.minLevel
}

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	for _, a := range h.attrs {
		attrs[a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, capturedLogRecord{
		Level:   r.Level,
		Message: r.Message,
		Attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	next := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	next = append(next, h.attrs...)
	next = append(next, attrs...)
	return &captureHandler{
		minLevel: h.minLevel,
		mu:       h.mu,
		records:  h.records,
		attrs:    next,
	}
}

func (h *captureHandler) WithGroup(_ string) slog.Handler {
	return h
}

func (h *captureHandler) Records() []capturedLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]capturedLogRecord, len(*h.records))
	copy(out, *h.records)
	return out
}

func TestEffectiveLogLevel(t *testing.T) {
	if got := effectiveLogLevel(nil); got != "info" {
		t.Fatalf("effectiveLogLevel(nil) = %q, want %q", got, "info")
	}
	cases := []struct {
		level slog.Level
		want  string
	}{
		{slog.LevelDebug, "debug"},
		{slog.LevelInfo, "info"},
		{slog.LevelWarn, "warn"},
		{slog.LevelError, "error"},
	}
	for _, tc := range cases {
		logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: tc.level}))
		if got := effectiveLogLevel(logger); got != tc.want {
			t.Fatalf("effectiveLogLevel(%v) = %q, want %q", tc.level, got, tc.want)
		}
	}
}

func TestLogWorkerStartup(t *testing.T) {
	t.Run("default summary config", func(t *testing.T) {
		h := newCaptureHandler(slog.LevelInfo)
		logger := slog.New(h)

		logWorkerStartup(logger, worker.Options{
			CoordinatorURL:    "wss://coord.example.com/ws/worker",
			MaxConcurrentRuns: 4,
		})

		recs := h.Records()
		if len(recs) != 1 {
			t.Fatalf("len(records) = %d, want 1", len(recs))
		}
		r := recs[0]
		if r.Level != slog.LevelInfo || r.Message != "foregent worker starting" {
			t.Fatalf("unexpected log record: %+v", r)
		}
		if r.Attrs["log_level"] != "info" {
			t.Fatalf("log_level = %v, want info", r.Attrs["log_level"])
		}
		if r.Attrs["summary_cli"] != worker.DefaultSummaryCLI {
			t.Fatalf("summary_cli = %v, want %q", r.Attrs["summary_cli"], worker.DefaultSummaryCLI)
		}
		if r.Attrs["summary_model"] != worker.DefaultSummaryModel {
			t.Fatalf("summary_model = %v, want %q", r.Attrs["summary_model"], worker.DefaultSummaryModel)
		}
		if r.Attrs["summary_interval"] != worker.DefaultSummaryInterval {
			t.Fatalf("summary_interval = %v, want %v", r.Attrs["summary_interval"], worker.DefaultSummaryInterval)
		}
	})

	t.Run("summary_cli none clears effective summary_model", func(t *testing.T) {
		h := newCaptureHandler(slog.LevelDebug)
		logger := slog.New(h)

		logWorkerStartup(logger, worker.Options{
			CoordinatorURL:    "wss://coord.example.com/ws/worker",
			MaxConcurrentRuns: 2,
			Summary: worker.SummaryConfig{
				Interval: 45 * time.Second,
				CLI:      "none",
				Model:    "sonnet",
			},
		})

		recs := h.Records()
		if len(recs) != 1 {
			t.Fatalf("len(records) = %d, want 1", len(recs))
		}
		r := recs[0]
		if r.Attrs["log_level"] != "debug" {
			t.Fatalf("log_level = %v, want debug", r.Attrs["log_level"])
		}
		if r.Attrs["summary_cli"] != "none" {
			t.Fatalf("summary_cli = %v, want none", r.Attrs["summary_cli"])
		}
		if r.Attrs["summary_model"] != "" {
			t.Fatalf("summary_model = %q, want empty when CLI=none", r.Attrs["summary_model"])
		}
		if r.Attrs["summary_interval"] != 45*time.Second {
			t.Fatalf("summary_interval = %v, want 45s", r.Attrs["summary_interval"])
		}
	})
}
