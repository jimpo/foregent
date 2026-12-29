package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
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
	case "status":
		if err := runStatus(os.Args[2:], os.Stdout, os.Getenv, nil, time.Now); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return
			}
			fmt.Fprintf(os.Stderr, "foregent status: %v\n", err)
			os.Exit(1)
		}
		return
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
  foregent worker activity [--ephemeral] <thought|elicitation|error> [body]
  foregent status [--coordinator <url>] [--token <bearer>] [-v|--verbose] [--json]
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
	linearCtx, linearCancel := context.WithTimeout(context.Background(), 15*time.Second)
	viewerID, err := linearClient.ViewerID(linearCtx)
	linearCancel()
	if err != nil {
		return fmt.Errorf("authenticate linear app: %w", err)
	}
	logger.Info("linear app authenticated", "viewer_id", viewerID)

	ghAuth, err := loadGitHubAppAuth()
	if err != nil {
		return err
	}
	ghSecret := os.Getenv("GITHUB_WEBHOOK_SECRET")
	if ghSecret != "" && ghAuth == nil {
		return fmt.Errorf("GITHUB_APP_ID and GITHUB_APP_PRIVATE_KEY (or GITHUB_APP_PRIVATE_KEY_FILE) are required when GITHUB_WEBHOOK_SECRET is set")
	}
	var botLogin string
	if ghAuth != nil {
		idCtx, idCancel := context.WithTimeout(context.Background(), 15*time.Second)
		botID, err := ghAuth.BotIdentity(idCtx)
		idCancel()
		if err != nil {
			return fmt.Errorf("discover github app bot identity: %w", err)
		}
		botLogin = botID.Login
		logger.Info("github app authenticated", "bot_login", botID.Login, "git_email", botID.GitAuthorEmail)
	} else {
		logger.Warn("GitHub App auth not configured; Workers will not receive GitHub credentials")
	}

	coordOpts := coordinator.Options{
		Config:              cfg,
		LinearClient:        linearClient,
		LinearWebhookSecret: os.Getenv("LINEAR_WEBHOOK_SECRET"),
		WorkerTokens:        workerTokens,
		StatusToken:         os.Getenv("STATUS_TOKEN"),
		Logger:              logger,
	}
	if ghAuth != nil {
		coordOpts.GitHubAuth = ghAuth
	}
	coord := coordinator.New(coordOpts)

	if ghSecret != "" {
		ghClient := github.NewClient(os.Getenv("GITHUB_API_URL"), ghAuth, nil)
		ghClient.Logger = logger
		coord.SetGitHubHandler(github.NewWebhookHandler(cfg, ghSecret, botLogin, ghClient, coord, logger))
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
	if len(args) > 0 && args[0] == "activity" {
		return runWorkerActivity(args[1:], os.Stdin, os.Stdout, os.Stderr)
	}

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

func runWorkerActivity(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	const activityUsage = `Usage: foregent worker activity [--ephemeral] <thought|elicitation|error> [body]

Posts an AgentActivity to Linear using FOREGENT_LINEAR_SESSION_ID and
LINEAR_API_TOKEN (optional LINEAR_API_URL). Reads body from stdin if omitted
or "-". Do not post "response"; end your turn with your final summary instead.
`
	var ephemeral bool
	var positional []string
	for _, arg := range args {
		switch arg {
		case "-h", "--help":
			_, _ = io.WriteString(stdout, activityUsage)
			return nil
		case "--ephemeral":
			ephemeral = true
		default:
			positional = append(positional, arg)
		}
	}
	if len(positional) == 0 {
		_, _ = io.WriteString(stderr, activityUsage)
		return fmt.Errorf("missing activity type")
	}

	actType := positional[0]
	switch actType {
	case "thought", "elicitation", "error":
	case "response":
		return fmt.Errorf("do not post 'response' via foregent worker activity; end your turn with your final summary text")
	default:
		return fmt.Errorf("unsupported activity type %q (want thought, elicitation, or error)", actType)
	}
	if ephemeral && actType != "thought" {
		return fmt.Errorf("--ephemeral is only supported for 'thought' activities")
	}

	sessionID := strings.TrimSpace(os.Getenv("FOREGENT_LINEAR_SESSION_ID"))
	apiToken := strings.TrimSpace(os.Getenv("LINEAR_API_TOKEN"))
	if sessionID == "" {
		return fmt.Errorf("FOREGENT_LINEAR_SESSION_ID is not set")
	}
	if apiToken == "" {
		return fmt.Errorf("LINEAR_API_TOKEN is not set")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var body string
	if len(positional) == 1 || positional[1] == "-" {
		if len(positional) > 2 {
			return fmt.Errorf("'-' cannot be combined with additional body arguments")
		}
		if len(positional) == 1 {
			if f, ok := stdin.(*os.File); ok {
				if fi, err := f.Stat(); err == nil && (fi.Mode()&os.ModeCharDevice) != 0 {
					return fmt.Errorf("activity body required (pass an argument or pipe stdin)")
				}
			}
		}
		type readRes struct {
			data []byte
			err  error
		}
		ch := make(chan readRes, 1)
		go func() {
			data, err := io.ReadAll(stdin)
			ch <- readRes{data: data, err: err}
		}()
		select {
		case res := <-ch:
			if res.err != nil {
				return fmt.Errorf("read stdin: %w", res.err)
			}
			body = string(res.data)
		case <-ctx.Done():
			return fmt.Errorf("read stdin: %w", ctx.Err())
		}
	} else {
		body = strings.Join(positional[1:], " ")
	}
	if strings.TrimSpace(body) == "" {
		return fmt.Errorf("activity body must not be empty")
	}

	in := linear.ActivityInput{
		AgentSessionID: sessionID,
		Content:        map[string]any{"type": actType, "body": body},
	}
	if ephemeral {
		in.Ephemeral = &ephemeral
	}

	id, err := linear.PostAgentActivity(ctx, strings.TrimSpace(os.Getenv("LINEAR_API_URL")), apiToken, in, nil)
	if err != nil {
		return err
	}
	if id != "" {
		_, _ = fmt.Fprintln(stdout, id)
	}
	return nil
}

func loadGitHubAppAuth() (*github.AppAuth, error) {
	appID := strings.TrimSpace(os.Getenv("GITHUB_APP_ID"))
	keyPEM := os.Getenv("GITHUB_APP_PRIVATE_KEY")
	keyFile := strings.TrimSpace(os.Getenv("GITHUB_APP_PRIVATE_KEY_FILE"))
	rawInstID := strings.TrimSpace(os.Getenv("GITHUB_INSTALLATION_ID"))

	if appID == "" && strings.TrimSpace(keyPEM) == "" && keyFile == "" && rawInstID == "" {
		return nil, nil
	}
	if appID == "" {
		return nil, fmt.Errorf("GITHUB_APP_ID is required when GitHub App auth is configured")
	}
	if strings.TrimSpace(keyPEM) == "" {
		if keyFile == "" {
			return nil, fmt.Errorf("GITHUB_APP_PRIVATE_KEY or GITHUB_APP_PRIVATE_KEY_FILE is required when GitHub App auth is configured")
		}
		data, err := os.ReadFile(keyFile)
		if err != nil {
			return nil, fmt.Errorf("read GITHUB_APP_PRIVATE_KEY_FILE %s: %w", keyFile, err)
		}
		keyPEM = string(data)
		if strings.TrimSpace(keyPEM) == "" {
			return nil, fmt.Errorf("GITHUB_APP_PRIVATE_KEY_FILE %s is empty", keyFile)
		}
	}

	var instID int64
	if rawInstID != "" {
		parsed, err := strconv.ParseInt(rawInstID, 10, 64)
		if err != nil || parsed <= 0 {
			return nil, fmt.Errorf("GITHUB_INSTALLATION_ID must be a positive integer")
		}
		instID = parsed
	}

	return github.NewAppAuth(github.AppAuthOptions{
		APIURL:         os.Getenv("GITHUB_API_URL"),
		AppID:          appID,
		PrivateKeyPEM:  keyPEM,
		InstallationID: instID,
	})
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
