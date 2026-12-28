package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/coordinator"
	"github.com/jimpo/foregent/internal/github"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/worker"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "coordinator":
		err = runCoordinator(os.Args[2:], logger)
	case "worker":
		err = runWorker(os.Args[2:], logger)
	case "-h", "--help", "help":
		usage()
		return
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", os.Args[1])
		usage()
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("foregent exited with error", "err", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `Usage:
  foregent coordinator --config <path> [--listen :8080]
  foregent worker --coordinator <wss://...> [--work-root ~/.foregent] [--max-concurrent-runs 3] [--tags a,b] [--worker-id name]
`)
}

func runCoordinator(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("coordinator", flag.ContinueOnError)
	configPath := fs.String("config", "", "path to Coordinator TOML config")
	listenAddr := fs.String("listen", ":8080", "HTTP listen address")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *configPath == "" {
		return fmt.Errorf("--config is required")
	}

	workerTokens := splitCSV(os.Getenv("WORKER_TOKENS"))
	if len(workerTokens) == 0 {
		return fmt.Errorf("WORKER_TOKENS environment variable is required")
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		return err
	}

	linearAPIURL := os.Getenv("LINEAR_API_URL")
	tokens := linear.NewTokenProvider(linearAPIURL, os.Getenv("LINEAR_CLIENT_ID"), os.Getenv("LINEAR_CLIENT_SECRET"), nil)
	linearClient := linear.NewClient(linearAPIURL, tokens, nil)

	coord := coordinator.New(coordinator.Options{
		Config:              cfg,
		LinearClient:        linearClient,
		LinearWebhookSecret: os.Getenv("LINEAR_WEBHOOK_SECRET"),
		WorkerTokens:        workerTokens,
		StatusToken:         os.Getenv("STATUS_TOKEN"),
		Logger:              logger,
	})

	if ghSecret := os.Getenv("GITHUB_WEBHOOK_SECRET"); ghSecret != "" {
		if strings.TrimSpace(cfg.GitHubBotUsername) == "" {
			return fmt.Errorf("github_bot_username must be set in config when GITHUB_WEBHOOK_SECRET is configured (prevents self-reply webhook loops)")
		}
		ghToken := os.Getenv("GITHUB_TOKEN")
		if ghToken == "" {
			logger.Warn("GITHUB_TOKEN is unset; issue_comment lookups, stale CI head_sha checks, and push-to-default conflict wakes are disabled")
		}
		ghClient := github.NewClient(os.Getenv("GITHUB_API_URL"), ghToken, nil)
		ghClient.Logger = logger
		coord.SetGitHubHandler(github.NewWebhookHandler(cfg, ghSecret, ghClient, coord, logger))
	}

	srv := &http.Server{
		Addr:              *listenAddr,
		Handler:           coord.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("foregent coordinator listening", "addr", *listenAddr)
		errCh <- srv.ListenAndServe()
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		logger.Info("shutting down coordinator")
		coord.Close()
		shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutCtx)
	}
}

func runWorker(args []string, logger *slog.Logger) error {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	coordURL := fs.String("coordinator", "", "Coordinator WebSocket URL (e.g. wss://.../ws/worker)")
	workRoot := fs.String("work-root", "", "local work root directory (default ~/.foregent)")
	workerID := fs.String("worker-id", "", "worker identifier (default hostname)")
	maxRuns := fs.Int("max-concurrent-runs", 3, "maximum concurrent Harness Turns")
	tagsFlag := fs.String("tags", "", "comma-separated worker tags")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *coordURL == "" {
		return fmt.Errorf("--coordinator is required")
	}

	// Read and immediately scrub FOREGENT_WORKER_TOKEN from process env so Harnesses
	// and hooks never inherit it.
	workerToken := strings.TrimSpace(os.Getenv("FOREGENT_WORKER_TOKEN"))
	_ = os.Unsetenv("FOREGENT_WORKER_TOKEN")
	if workerToken == "" {
		return fmt.Errorf("FOREGENT_WORKER_TOKEN environment variable is required")
	}

	harnesses := harness.DefaultRegistry()
	if len(harnesses) == 0 {
		return fmt.Errorf("no supported Harness binaries found on PATH")
	}

	wk, err := worker.New(worker.Options{
		WorkerID:          *workerID,
		CoordinatorURL:    *coordURL,
		Token:             workerToken,
		WorkRoot:          *workRoot,
		Tags:              splitCSV(*tagsFlag),
		MaxConcurrentRuns: *maxRuns,
		GitHubToken:       os.Getenv("GITHUB_TOKEN"),
		Harnesses:         harnesses,
		Logger:            logger,
	})
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger.Info("foregent worker starting", "coordinator", *coordURL, "max_concurrent_runs", *maxRuns)
	return wk.Run(ctx)
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	var out []string
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
