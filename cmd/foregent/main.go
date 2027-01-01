package main

import (
	"bytes"
	"context"
	"encoding/json"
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
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "coordinator":
		err = runCoordinator(os.Args[2:])
	case "worker":
		err = runWorker(os.Args[2:])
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
		newLogger(os.Stderr, slog.LevelInfo).Error("foregent exited with error", "err", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintf(os.Stderr, `Usage:
  foregent coordinator --config <path> [--listen :8080] [--log-level info]
  foregent worker --coordinator <wss://...> [--work-root ~/.foregent] [--max-concurrent-runs 3] [--tags a,b] [--worker-id name] [--summary-interval 30s] [--summary-cli claude] [--summary-model haiku] [--log-level info]
  foregent worker activity [--ephemeral] <thought|elicitation|error> [body]
  foregent worker plan (--done|--in-progress|--pending|--canceled <step>)... | -
  foregent status [--coordinator <url>] [--token <bearer>] [-v|--verbose] [--json]
`)
}

func newLogger(w io.Writer, level slog.Level) *slog.Logger {
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level}))
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("must be one of debug, info, warn, error (got %q)", raw)
	}
}

func resolveLogLevel(flagVal string, flagSet bool, getenv func(string) string) (slog.Level, error) {
	if flagSet {
		lvl, err := parseLogLevel(flagVal)
		if err != nil {
			return 0, fmt.Errorf("invalid --log-level: %w", err)
		}
		return lvl, nil
	}
	if getenv != nil {
		if envVal := getenv("FOREGENT_LOG_LEVEL"); strings.TrimSpace(envVal) != "" {
			lvl, err := parseLogLevel(envVal)
			if err != nil {
				return 0, fmt.Errorf("invalid FOREGENT_LOG_LEVEL: %w", err)
			}
			return lvl, nil
		}
	}
	return slog.LevelInfo, nil
}

func flagWasSet(fs *flag.FlagSet, name string) bool {
	var set bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			set = true
		}
	})
	return set
}

type coordinatorFlags struct {
	configPath string
	listenAddr string
	logLevel   slog.Level
}

func parseCoordinatorFlags(args []string, stderr io.Writer, getenv func(string) string) (coordinatorFlags, error) {
	fs := flag.NewFlagSet("coordinator", flag.ContinueOnError)
	if stderr != nil {
		fs.SetOutput(stderr)
	}
	configPath := fs.String("config", "", "path to Coordinator TOML config")
	listenAddr := fs.String("listen", ":8080", "HTTP listen address")
	logLevelFlag := fs.String("log-level", "", "log level: debug, info, warn, or error (default info, or FOREGENT_LOG_LEVEL)")
	if err := fs.Parse(args); err != nil {
		return coordinatorFlags{}, err
	}
	if *configPath == "" {
		return coordinatorFlags{}, fmt.Errorf("--config is required")
	}
	logLevel, err := resolveLogLevel(*logLevelFlag, flagWasSet(fs, "log-level"), getenv)
	if err != nil {
		return coordinatorFlags{}, err
	}
	return coordinatorFlags{
		configPath: *configPath,
		listenAddr: *listenAddr,
		logLevel:   logLevel,
	}, nil
}

func runCoordinator(args []string) error {
	flags, err := parseCoordinatorFlags(args, os.Stderr, os.Getenv)
	if err != nil {
		return err
	}
	logger := newLogger(os.Stderr, flags.logLevel)

	workerTokens := splitCSV(os.Getenv("WORKER_TOKENS"))
	if len(workerTokens) == 0 {
		return fmt.Errorf("WORKER_TOKENS environment variable is required")
	}

	cfg, err := config.Load(flags.configPath)
	if err != nil {
		return err
	}

	linearAPIURL := os.Getenv("LINEAR_API_URL")
	tokens := linear.NewTokenProvider(linearAPIURL, os.Getenv("LINEAR_CLIENT_ID"), os.Getenv("LINEAR_CLIENT_SECRET"), nil)
	tokens.Logger = logger
	linearClient := linear.NewClient(linearAPIURL, tokens, nil)
	linearClient.Logger = logger
	linearCtx, linearCancel := context.WithTimeout(context.Background(), 15*time.Second)
	viewerID, err := linearClient.ViewerID(linearCtx)
	linearCancel()
	if err != nil {
		return fmt.Errorf("authenticate linear app: %w", err)
	}
	logger.Info("linear app authenticated", "viewer_id", viewerID)

	ghAuth, err := loadGitHubAppAuth(logger)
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
		Addr:              flags.listenAddr,
		Handler:           coord.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		logger.Info("foregent coordinator listening",
			"addr", flags.listenAddr,
			"log_level", effectiveLogLevel(logger),
			"repos", len(cfg.Repos),
		)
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

func parseWorkerFlags(args []string, stderr io.Writer, getenv func(string) string) (worker.Options, slog.Level, error) {
	fs := flag.NewFlagSet("worker", flag.ContinueOnError)
	if stderr != nil {
		fs.SetOutput(stderr)
	}
	coordURL := fs.String("coordinator", "", "Coordinator WebSocket URL (e.g. wss://.../ws/worker)")
	workRoot := fs.String("work-root", "", "local work root directory (default ~/.foregent)")
	workerID := fs.String("worker-id", "", "worker identifier (default hostname)")
	maxRuns := fs.Int("max-concurrent-runs", 3, "maximum concurrent Harness Turns")
	tagsFlag := fs.String("tags", "", "comma-separated worker tags")
	summaryInterval := fs.Duration("summary-interval", worker.DefaultSummaryInterval, "interval between ephemeral Turn summaries")
	summaryCLI := fs.String("summary-cli", worker.DefaultSummaryCLI, "headless summarizer CLI (claude or none)")
	summaryModel := fs.String("summary-model", worker.DefaultSummaryModel, "model ID for the summary CLI")
	logLevelFlag := fs.String("log-level", "", "log level: debug, info, warn, or error (default info, or FOREGENT_LOG_LEVEL)")
	if err := fs.Parse(args); err != nil {
		return worker.Options{}, 0, err
	}
	if *coordURL == "" {
		return worker.Options{}, 0, fmt.Errorf("--coordinator is required")
	}
	if *summaryInterval <= 0 {
		return worker.Options{}, 0, fmt.Errorf("--summary-interval must be positive (got %v)", *summaryInterval)
	}
	switch *summaryCLI {
	case "claude", "none":
	default:
		return worker.Options{}, 0, fmt.Errorf("--summary-cli must be %q or %q (got %q)", "claude", "none", *summaryCLI)
	}
	logLevel, err := resolveLogLevel(*logLevelFlag, flagWasSet(fs, "log-level"), getenv)
	if err != nil {
		return worker.Options{}, 0, err
	}

	return worker.Options{
		WorkerID:          *workerID,
		CoordinatorURL:    *coordURL,
		WorkRoot:          *workRoot,
		Tags:              splitCSV(*tagsFlag),
		MaxConcurrentRuns: *maxRuns,
		Summary: worker.SummaryConfig{
			Interval: *summaryInterval,
			CLI:      *summaryCLI,
			Model:    *summaryModel,
		},
	}, logLevel, nil
}

func runWorker(args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "activity":
			return runWorkerActivity(args[1:], os.Stdin, os.Stdout, os.Stderr)
		case "plan":
			return runWorkerPlan(args[1:], os.Stdin, os.Stdout, os.Stderr)
		}
	}

	opts, logLevel, err := parseWorkerFlags(args, os.Stderr, os.Getenv)
	if err != nil {
		return err
	}
	logger := newLogger(os.Stderr, logLevel)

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

	opts.Token = workerToken
	opts.Harnesses = harnesses
	opts.Logger = logger

	wk, err := worker.New(opts)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logWorkerStartup(logger, opts)
	return wk.Run(ctx)
}

func effectiveLogLevel(logger *slog.Logger) string {
	if logger == nil {
		return "info"
	}
	ctx := context.Background()
	switch {
	case logger.Enabled(ctx, slog.LevelDebug):
		return "debug"
	case logger.Enabled(ctx, slog.LevelInfo):
		return "info"
	case logger.Enabled(ctx, slog.LevelWarn):
		return "warn"
	default:
		return "error"
	}
}

func logWorkerStartup(logger *slog.Logger, opts worker.Options) {
	if logger == nil {
		return
	}
	effSummary := opts.Summary.Effective()
	logger.Info("foregent worker starting",
		"coordinator", opts.CoordinatorURL,
		"max_concurrent_runs", opts.MaxConcurrentRuns,
		"log_level", effectiveLogLevel(logger),
		"summary_cli", effSummary.CLI,
		"summary_model", effSummary.Model,
		"summary_interval", effSummary.Interval,
	)
}

func linearSessionEnv() (sessionID, apiToken string, err error) {
	sessionID = strings.TrimSpace(os.Getenv("FOREGENT_LINEAR_SESSION_ID"))
	apiToken = strings.TrimSpace(os.Getenv("LINEAR_API_TOKEN"))
	if sessionID == "" {
		return "", "", fmt.Errorf("FOREGENT_LINEAR_SESSION_ID is not set")
	}
	if apiToken == "" {
		return "", "", fmt.Errorf("LINEAR_API_TOKEN is not set")
	}
	return sessionID, apiToken, nil
}

func readStdin(ctx context.Context, stdin io.Reader, checkTTY bool, ttyErr string) ([]byte, error) {
	if checkTTY {
		if f, ok := stdin.(*os.File); ok {
			if fi, err := f.Stat(); err == nil && (fi.Mode()&os.ModeCharDevice) != 0 {
				return nil, errors.New(ttyErr)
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
			return nil, fmt.Errorf("read stdin: %w", res.err)
		}
		return res.data, nil
	case <-ctx.Done():
		return nil, fmt.Errorf("read stdin: %w", ctx.Err())
	}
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

	sessionID, apiToken, err := linearSessionEnv()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	var body string
	if len(positional) == 1 || positional[1] == "-" {
		if len(positional) > 2 {
			return fmt.Errorf("'-' cannot be combined with additional body arguments")
		}
		data, err := readStdin(ctx, stdin, len(positional) == 1, "activity body required (pass an argument or pipe stdin)")
		if err != nil {
			return err
		}
		body = string(data)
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

func runWorkerPlan(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	const planUsage = `Usage: foregent worker plan (--done|--in-progress|--pending|--canceled <step>)... | -

Updates the Linear AgentSession plan checklist using FOREGENT_LINEAR_SESSION_ID
and LINEAR_API_TOKEN (optional LINEAR_API_URL). Repeatable flags preserve step
order (--completed is an alias for --done). When no flags are given, reads a
JSON array of {"content","status"} entries (or {"entries":[...]}) from stdin.
`
	fs := flag.NewFlagSet("plan", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var entries []linear.PlanEntry
	addStep := func(status string) func(string) error {
		return func(content string) error {
			entries = append(entries, linear.PlanEntry{Content: content, Status: status})
			return nil
		}
	}
	fs.Func("done", "add completed step", addStep(linear.PlanStatusCompleted))
	fs.Func("completed", "alias for --done", addStep(linear.PlanStatusCompleted))
	fs.Func("in-progress", "add inProgress step", addStep(linear.PlanStatusInProgress))
	fs.Func("pending", "add pending step", addStep(linear.PlanStatusPending))
	fs.Func("canceled", "add canceled step", addStep(linear.PlanStatusCanceled))

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, planUsage)
			return nil
		}
		_, _ = io.WriteString(stderr, planUsage)
		return err
	}

	if len(entries) > 0 && fs.NArg() > 0 {
		return fmt.Errorf("cannot mix plan step flags with positional arguments")
	}

	if len(entries) == 0 {
		pos := fs.Args()
		if len(pos) > 1 || (len(pos) == 1 && pos[0] != "-") {
			return fmt.Errorf("unexpected positional arguments (pass step flags or pipe JSON via stdin / '-')")
		}
	}

	sessionID, apiToken, err := linearSessionEnv()
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if len(entries) == 0 {
		data, err := readStdin(ctx, stdin, fs.NArg() == 0, "plan entries required (pass step flags or pipe JSON on stdin)")
		if err != nil {
			return err
		}
		entries, err = parsePlanJSON(data)
		if err != nil {
			return err
		}
	}

	return linear.UpdateAgentSessionPlan(ctx, strings.TrimSpace(os.Getenv("LINEAR_API_URL")), apiToken, sessionID, entries, nil)
}

func parsePlanJSON(data []byte) ([]linear.PlanEntry, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("plan JSON input is empty")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()

	var entries []linear.PlanEntry
	switch trimmed[0] {
	case '[':
		if err := dec.Decode(&entries); err != nil {
			return nil, fmt.Errorf("parse plan JSON: %w", err)
		}
	case '{':
		var wrapper struct {
			Entries []linear.PlanEntry `json:"entries"`
		}
		if err := dec.Decode(&wrapper); err != nil {
			return nil, fmt.Errorf("parse plan JSON: %w", err)
		}
		entries = wrapper.Entries
	default:
		return nil, fmt.Errorf("parse plan JSON: expected JSON array or {\"entries\": [...]}")
	}

	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("parse plan JSON: unexpected trailing data")
	}
	return entries, nil
}

func loadGitHubAppAuth(logger *slog.Logger) (*github.AppAuth, error) {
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
		Logger:         logger,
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
