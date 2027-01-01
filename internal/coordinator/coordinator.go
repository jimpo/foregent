package coordinator

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/jimpo/foregent/internal/config"
	"github.com/jimpo/foregent/internal/linear"
	"github.com/jimpo/foregent/internal/protocol"
)

const (
	defaultStartupGrace   = 60 * time.Second
	defaultCleanupTimeout = 60 * time.Second
	wsWriteTimeout        = 10 * time.Second
	wsPingInterval        = 20 * time.Second
	registerTimeout       = 15 * time.Second
)

// knownHarnesses lists built-in Harness names so typos like [harness=typo] fail
// loudly instead of sitting queued forever.
var knownHarnesses = map[string]bool{
	"agy":    true,
	"claude": true,
	"codex":  true,
	"pi":     true,
}

type turnSeqKey struct {
	turnID string
	seq    int64
	isDone bool
}

// GitHubAuth mints per-owner GitHub App installation tokens and provides the bot's git identity.
type GitHubAuth interface {
	InstallationToken(ctx context.Context, owner string) (string, error)
	GitIdentity(ctx context.Context) (name, email string, err error)
}

// Options configures a Coordinator instance.
type Options struct {
	Config              *config.Config
	LinearClient        *linear.Client
	LinearWebhookSecret string
	WorkerTokens        []string
	StatusToken         string
	StartupGrace        time.Duration
	CleanupTimeout      time.Duration
	DebounceDelay       time.Duration
	Logger              *slog.Logger
	GitHubHandler       http.Handler
	GitHubAuth          GitHubAuth
}

// Coordinator is the stateless HTTP/WebSocket hub bridging Linear/GitHub webhooks
// to connected Workers.
type Coordinator struct {
	cfg           *config.Config
	linear        *linear.Client
	linearSecret  string
	workerTokens  map[string]struct{}
	statusToken   string
	startupGrace  time.Duration
	cleanupWait   time.Duration
	startedAt     time.Time
	logger        *slog.Logger
	deduper       *linear.Deduper
	streamer      *SessionStreamer
	debouncer     *IssueDebouncer
	githubHandler http.Handler
	githubAuth    GitHubAuth

	genCounter atomic.Uint64

	mu                sync.Mutex
	workers           map[string]*connectedWorker
	issues            map[string]*issueState   // issueKey -> state
	sessionIndex      map[string]string        // linearSessionID -> issueKey
	queued            []*queuedTurn            // wake-before-fork queue
	pendingUnknown    map[string][]func()      // sessionID -> callbacks held during startup grace
	pendingSteers     map[string]*pendingSteer // steerID -> steer info
	steerSeq          uint64
	pendingStops      map[string][]protocol.StopTurnFrame
	pendingCleanups   map[string][]protocol.CleanupIssueFrame
	stopRequested     map[string]bool // turnID -> stop requested before turn_done
	dispatchingTurns  map[string]bool // turnID -> currently fetching token in dispatchStartTurn
	dispatchedTurns   map[string]dispatchedTurn
	inflightSeqs      map[turnSeqKey]bool // false=in-flight, true=posted awaiting ack send
	lastLinearWebhook time.Time
	lastGitHubWebhook time.Time
}

type connectedWorker struct {
	id                string
	connGen           uint64
	tags              map[string]struct{}
	harnesses         map[string]struct{}
	clonedRepos       map[string]struct{}
	maxConcurrentRuns int
	activeTurns       map[string]string // turnID -> issueKey
	sendCh            chan []byte
	cancel            context.CancelFunc
	logger            *slog.Logger
	closed            bool
}

// enqueueLocked sends frame on the worker's writer channel. If the channel is full,
// it closes the connection to force a clean reconnect + register reconciliation.
func (w *connectedWorker) enqueueLocked(frame any) bool {
	if w == nil || w.closed {
		return false
	}
	data, err := protocol.MarshalFrame(frame)
	if err != nil {
		if w.logger != nil {
			w.logger.Warn("failed to marshal worker frame", "worker", w.id, "err", err)
		}
		return false
	}
	select {
	case w.sendCh <- data:
		return true
	default:
		if w.logger != nil {
			w.logger.Warn("worker send queue full; closing connection", "worker", w.id)
		}
		w.closed = true
		if w.cancel != nil {
			w.cancel()
		}
		return false
	}
}

func (w *connectedWorker) hasAllTags(required []string) bool {
	for _, t := range required {
		if _, ok := w.tags[t]; !ok {
			return false
		}
	}
	return true
}

func (w *connectedWorker) freeSlots() int {
	return w.maxConcurrentRuns - len(w.activeTurns)
}

type issueState struct {
	issueKey         string
	issueID          string
	assigneeID       string
	assigneeKnown    bool
	repoName         string
	branchName       string
	baseBranch       string
	ownerWorkerID    string
	primarySessionID string
	sessions         map[string]*sessionState
	activeTurnID     string
	activeSessionID  string
	cleanupPending   bool
	cleanupGen       uint64
	cleanupTimer     *time.Timer
	gen              uint64
}

type sessionState struct {
	linearSessionID  string
	issueKey         string
	harness          string
	model            string
	harnessSessionID string
	delegated        bool
	createdAt        time.Time
	awaitingRepo     bool
	cachedIssue      *linear.Issue
	cachedGuidance   []linear.GuidanceItem
	cachedTrigger    string
}

type queuedTurn struct {
	linearSessionID string
	issueKey        string
	isInitial       bool
	delegated       bool
	prompt          string // populated for initial turns; follow-ups resolve rawMessage at dispatch
	rawMessage      string // populated for follow-ups so resumeSessionID/prompt are resolved lazily
	repo            config.RepoConfig
	branchName      string
	baseBranch      string
	harness         string
	model           string
	lastWaitReason  string
}

type pendingSteer struct {
	steerID         string
	order           uint64
	turnID          string
	linearSessionID string
	issueKey        string
	message         string
}

type dispatchedTurn struct {
	workerID string
	frame    protocol.StartTurnFrame
}

// New constructs a Coordinator.
func New(opts Options) *Coordinator {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.StartupGrace < 0 {
		opts.StartupGrace = 0
	} else if opts.StartupGrace == 0 {
		opts.StartupGrace = defaultStartupGrace
	}
	if opts.CleanupTimeout <= 0 {
		opts.CleanupTimeout = defaultCleanupTimeout
	}
	debounceDelay := opts.DebounceDelay
	if debounceDelay <= 0 && opts.Config != nil {
		debounceDelay = time.Duration(opts.Config.DebounceSeconds) * time.Second
	}

	tokens := make(map[string]struct{}, len(opts.WorkerTokens))
	for _, t := range opts.WorkerTokens {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			tokens[trimmed] = struct{}{}
		}
	}

	var poster ActivityPoster
	if opts.LinearClient != nil {
		poster = opts.LinearClient
	}

	c := &Coordinator{
		cfg:              opts.Config,
		linear:           opts.LinearClient,
		linearSecret:     opts.LinearWebhookSecret,
		workerTokens:     tokens,
		statusToken:      opts.StatusToken,
		startupGrace:     opts.StartupGrace,
		cleanupWait:      opts.CleanupTimeout,
		startedAt:        time.Now(),
		logger:           opts.Logger,
		deduper:          linear.NewDeduper(256),
		streamer:         NewSessionStreamer(poster, opts.Logger),
		githubHandler:    opts.GitHubHandler,
		githubAuth:       opts.GitHubAuth,
		workers:          make(map[string]*connectedWorker),
		issues:           make(map[string]*issueState),
		sessionIndex:     make(map[string]string),
		pendingUnknown:   make(map[string][]func()),
		pendingSteers:    make(map[string]*pendingSteer),
		pendingStops:     make(map[string][]protocol.StopTurnFrame),
		pendingCleanups:  make(map[string][]protocol.CleanupIssueFrame),
		stopRequested:    make(map[string]bool),
		dispatchingTurns: make(map[string]bool),
		dispatchedTurns:  make(map[string]dispatchedTurn),
		inflightSeqs:     make(map[turnSeqKey]bool),
	}
	c.debouncer = NewIssueDebouncer(debounceDelay, c.deliverDebouncedWake)

	// Re-run scheduler once startup grace expires so any unowned mentions held
	// waiting for offline Workers proceed.
	if c.startupGrace > 0 {
		time.AfterFunc(c.startupGrace+10*time.Millisecond, func() {
			c.mu.Lock()
			c.scheduleLocked()
			c.mu.Unlock()
		})
	}
	return c
}

// SetGitHubHandler attaches the POST /webhooks/github handler.
func (c *Coordinator) SetGitHubHandler(h http.Handler) {
	c.mu.Lock()
	c.githubHandler = h
	c.mu.Unlock()
}

// RecordGitHubWebhook updates the last authentic GitHub webhook timestamp for /api/status.
func (c *Coordinator) RecordGitHubWebhook() {
	c.mu.Lock()
	c.lastGitHubWebhook = time.Now().UTC()
	c.mu.Unlock()
}

// ActiveIssueKeysForRepo returns tracked Issue keys in repoGitHub whose Repo uses
// mergePolicy (when non-empty).
func (c *Coordinator) ActiveIssueKeysForRepo(repoGitHub, mergePolicy string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var keys []string
	for key, is := range c.issues {
		if is.repoName == "" || is.cleanupPending {
			continue
		}
		repo, ok := c.cfg.Repos[is.repoName]
		if !ok || !strings.EqualFold(repo.GitHub, repoGitHub) {
			continue
		}
		if mergePolicy != "" && repo.MergePolicy != mergePolicy {
			continue
		}
		keys = append(keys, key)
	}
	return keys
}

// ResolveIssueForRepo maps a PR head branch (and its first extracted Issue key)
// to a tracked Issue key bound to repoGitHub. Exact branchName match wins first;
// otherwise only firstKey is considered so a branch like "jim/jim-100-follow-up-to-jim-42"
// can never wake JIM-42 when JIM-100 is untracked.
func (c *Coordinator) ResolveIssueForRepo(repoGitHub, branch, firstKey string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if branch != "" {
		for key, is := range c.issues {
			if is.cleanupPending || !c.issueMatchesRepoLocked(is, repoGitHub) {
				continue
			}
			if is.branchName == branch {
				return key
			}
		}
	}
	if firstKey != "" {
		if is, ok := c.issues[firstKey]; ok && !is.cleanupPending && c.issueMatchesRepoLocked(is, repoGitHub) {
			return firstKey
		}
	}
	return ""
}

func (c *Coordinator) issueMatchesRepoLocked(is *issueState, repoGitHub string) bool {
	if is == nil || is.repoName == "" {
		return false
	}
	repo, ok := c.cfg.Repos[is.repoName]
	return ok && strings.EqualFold(repo.GitHub, repoGitHub)
}

// EnqueueDebouncedWake adds a wake event to an Issue's debouncer if tracked (and
// matching ev.RepoGitHub when specified).
func (c *Coordinator) EnqueueDebouncedWake(issueKey string, ev WakeEvent) bool {
	c.mu.Lock()
	is, ok := c.issues[issueKey]
	if !ok || is.cleanupPending || (ev.RepoGitHub != "" && !c.issueMatchesRepoLocked(is, ev.RepoGitHub)) {
		c.mu.Unlock()
		return false
	}
	c.mu.Unlock()
	c.debouncer.Add(issueKey, ev)
	return true
}

// Close disconnects all active Worker WebSocket connections (used on graceful shutdown).
func (c *Coordinator) Close() {
	c.mu.Lock()
	cancels := make([]context.CancelFunc, 0, len(c.workers))
	for _, wk := range c.workers {
		wk.closed = true
		if wk.cancel != nil {
			cancels = append(cancels, wk.cancel)
		}
	}
	c.workers = make(map[string]*connectedWorker)
	c.mu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
}

// Handler returns the Coordinator's HTTP handler serving all routes.
func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", c.handleHealthz)
	mux.HandleFunc("GET /api/status", c.handleStatus)
	mux.HandleFunc("GET /ws/worker", c.handleWorkerWS)
	mux.HandleFunc("POST /webhooks/linear", c.handleLinearWebhook)
	mux.HandleFunc("POST /webhooks/github", c.handleGitHubWebhook)
	return mux
}

func (c *Coordinator) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (c *Coordinator) handleGitHubWebhook(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	h := c.githubHandler
	c.mu.Unlock()
	if h == nil {
		http.Error(w, "github webhooks not configured", http.StatusServiceUnavailable)
		return
	}
	h.ServeHTTP(w, r)
}

func (c *Coordinator) handleStatus(w http.ResponseWriter, r *http.Request) {
	if c.statusToken != "" {
		if bearerToken(r.Header.Get("Authorization")) != c.statusToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}

	c.mu.Lock()
	type workerStatus struct {
		ID                string   `json:"id"`
		Tags              []string `json:"tags,omitempty"`
		Harnesses         []string `json:"harnesses,omitempty"`
		ActiveRuns        int      `json:"active_runs"`
		MaxConcurrentRuns int      `json:"max_concurrent_runs"`
	}
	type sessionStatus struct {
		LinearSessionID string `json:"linear_session_id"`
		IssueKey        string `json:"issue_key"`
		Repo            string `json:"repo,omitempty"`
		Harness         string `json:"harness,omitempty"`
		Model           string `json:"model,omitempty"`
		WorkerID        string `json:"worker_id,omitempty"`
		ActiveTurnID    string `json:"active_turn_id,omitempty"`
		Delegated       bool   `json:"delegated"`
	}

	workers := make([]workerStatus, 0, len(c.workers))
	for _, wk := range c.workers {
		workers = append(workers, workerStatus{
			ID:                wk.id,
			Tags:              mapKeysSorted(wk.tags),
			Harnesses:         mapKeysSorted(wk.harnesses),
			ActiveRuns:        len(wk.activeTurns),
			MaxConcurrentRuns: wk.maxConcurrentRuns,
		})
	}
	sort.Slice(workers, func(i, j int) bool { return workers[i].ID < workers[j].ID })

	var sessions []sessionStatus
	for _, is := range c.issues {
		for _, ss := range is.sessions {
			activeTurn := ""
			if is.activeSessionID == ss.linearSessionID {
				activeTurn = is.activeTurnID
			}
			sessions = append(sessions, sessionStatus{
				LinearSessionID: ss.linearSessionID,
				IssueKey:        ss.issueKey,
				Repo:            is.repoName,
				Harness:         ss.harness,
				Model:           ss.model,
				WorkerID:        is.ownerWorkerID,
				ActiveTurnID:    activeTurn,
				Delegated:       ss.delegated,
			})
		}
	}
	sort.Slice(sessions, func(i, j int) bool { return sessions[i].LinearSessionID < sessions[j].LinearSessionID })

	resp := map[string]any{
		"workers":             workers,
		"sessions":            sessions,
		"queued_turns":        len(c.queued),
		"last_linear_webhook": formatOptionalTime(c.lastLinearWebhook),
		"last_github_webhook": formatOptionalTime(c.lastGitHubWebhook),
	}
	c.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func (c *Coordinator) handleWorkerWS(w http.ResponseWriter, r *http.Request) {
	// Fail closed: WORKER_TOKENS must be configured.
	if len(c.workerTokens) == 0 {
		http.Error(w, "worker authentication not configured", http.StatusServiceUnavailable)
		return
	}
	tok := bearerToken(r.Header.Get("Authorization"))
	if _, ok := c.workerTokens[tok]; !ok {
		c.logger.Warn("rejected unauthorized worker websocket connection", "remote_addr", r.RemoteAddr)
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}

	ws, err := websocket.Accept(w, r, nil)
	if err != nil {
		c.logger.Warn("websocket accept failed", "err", err)
		return
	}
	ws.SetReadLimit(protocol.MaxWSMessageBytes)
	defer ws.CloseNow()

	regCtx, cancelReg := context.WithTimeout(r.Context(), registerTimeout)
	_, raw, err := ws.Read(regCtx)
	cancelReg()
	if err != nil {
		c.logger.Warn("worker failed to send register", "err", err)
		return
	}
	var reg protocol.RegisterFrame
	if err := json.Unmarshal(raw, &reg); err != nil || reg.Type != protocol.TypeRegister || reg.WorkerID == "" {
		c.logger.Warn("invalid register frame", "err", err)
		return
	}

	connCtx, cancelConn := context.WithCancel(r.Context())
	defer cancelConn()

	connGen := c.genCounter.Add(1)
	wk := &connectedWorker{
		id:                reg.WorkerID,
		connGen:           connGen,
		tags:              toSet(reg.Tags),
		harnesses:         toSet(reg.Harnesses),
		clonedRepos:       toSet(reg.ClonedRepos),
		maxConcurrentRuns: max(reg.MaxConcurrentRuns, 1),
		activeTurns:       make(map[string]string),
		sendCh:            make(chan []byte, 256),
		cancel:            cancelConn,
		logger:            c.logger,
	}

	reportedIssues, unknownToRun := c.reconcileRegister(wk, reg)

	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-connCtx.Done():
				return
			case data, ok := <-wk.sendCh:
				if !ok {
					return
				}
				wctx, cancel := context.WithTimeout(connCtx, wsWriteTimeout)
				err := ws.Write(wctx, websocket.MessageText, data)
				cancel()
				if err != nil {
					c.logger.Debug("worker websocket write failed", "worker", wk.id, "err", err)
					cancelConn()
					return
				}
			case <-ticker.C:
				pctx, cancel := context.WithTimeout(connCtx, wsWriteTimeout)
				err := ws.Ping(pctx)
				cancel()
				if err != nil {
					c.logger.Debug("worker websocket ping failed", "worker", wk.id, "err", err)
					cancelConn()
					return
				}
			}
		}
	}()

	if len(unknownToRun) > 0 {
		// Run held startup-grace replies in arrival order.
		go func() {
			for _, fn := range unknownToRun {
				fn()
			}
		}()
	}

	if len(reportedIssues) > 0 && c.linear != nil {
		go c.reconcileTerminalIssues(reportedIssues)
	}

	defer func() {
		cancelConn()
		<-writeDone
		c.onWorkerDisconnect(wk.id, connGen)
	}()

	for {
		_, data, err := ws.Read(connCtx)
		if err != nil {
			c.logger.Debug("worker websocket read closed", "worker", wk.id, "err", err)
			return
		}
		c.handleWorkerFrame(wk.id, data)
	}
}

func (c *Coordinator) reconcileRegister(wk *connectedWorker, reg protocol.RegisterFrame) (reportedIssues []string, replayCallbacks []func()) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if prev, ok := c.workers[wk.id]; ok {
		c.logger.Warn("replacing existing worker connection with same ID", "worker", wk.id)
		prev.closed = true
		if prev.cancel != nil {
			prev.cancel()
		}
	}
	c.workers[wk.id] = wk
	c.logger.Info("worker registered",
		"worker", wk.id,
		"harnesses", reg.Harnesses,
		"max_concurrent_runs", wk.maxConcurrentRuns,
		"sessions", len(reg.Sessions),
		"unacked_events", len(reg.UnackedEvents),
		"unacked_done", len(reg.UnackedDone),
	)

	pendingCleanupKeys := make(map[string]bool)
	for _, cl := range c.pendingCleanups[wk.id] {
		pendingCleanupKeys[cl.IssueKey] = true
	}

	workerActive := make(map[string]bool)
	issueSeen := make(map[string]bool)

	for _, s := range reg.Sessions {
		if s.IssueKey == "" || s.LinearSessionID == "" {
			continue
		}
		// Ignore stale sessions for Issues queued for cleanup on this worker.
		if pendingCleanupKeys[s.IssueKey] {
			continue
		}
		// Never steal Issue ownership from another Worker that is actively running a Turn.
		if existing, ok := c.issues[s.IssueKey]; ok && existing.ownerWorkerID != "" && existing.ownerWorkerID != wk.id && existing.activeTurnID != "" {
			continue
		}
		issueSeen[s.IssueKey] = true
		is := c.ensureIssueLocked(s.IssueKey)
		is.ownerWorkerID = wk.id
		if s.Repo != "" {
			is.repoName = s.Repo
		}
		if s.BranchName != "" {
			is.branchName = s.BranchName
		}
		if s.BaseBranch != "" {
			is.baseBranch = s.BaseBranch
		}
		ss, ok := is.sessions[s.LinearSessionID]
		if !ok {
			ss = &sessionState{
				linearSessionID: s.LinearSessionID,
				issueKey:        s.IssueKey,
				createdAt:       s.CreatedAt,
			}
			is.sessions[s.LinearSessionID] = ss
		}
		ss.harness = s.Harness
		if s.Model != "" {
			ss.model = s.Model
		}
		ss.delegated = s.Delegated
		if s.HarnessSessionID != "" {
			ss.harnessSessionID = s.HarnessSessionID
		}
		if !s.CreatedAt.IsZero() {
			ss.createdAt = s.CreatedAt
		}
		c.sessionIndex[s.LinearSessionID] = s.IssueKey

		if s.ActiveTurnID != "" {
			workerActive[s.ActiveTurnID] = true
			wk.activeTurns[s.ActiveTurnID] = s.IssueKey
			is.activeTurnID = s.ActiveTurnID
			is.activeSessionID = s.LinearSessionID
			// If a stop was requested for this turn before/during disconnect, resend stop_turn.
			if c.stopRequested[s.ActiveTurnID] {
				wk.enqueueLocked(protocol.StopTurnFrame{
					Type:            protocol.TypeStopTurn,
					LinearSessionID: s.LinearSessionID,
					TurnID:          s.ActiveTurnID,
				})
			}
		}

		if cbs, ok := c.pendingUnknown[s.LinearSessionID]; ok {
			replayCallbacks = append(replayCallbacks, cbs...)
			delete(c.pendingUnknown, s.LinearSessionID)
		}
	}

	for key := range issueSeen {
		c.recomputePrimarySessionLocked(c.issues[key])
		reportedIssues = append(reportedIssues, key)
	}

	// Process unacked TurnEvents and TurnDones inline atomically (without scheduling yet).
	for _, ev := range reg.UnackedEvents {
		c.handleTurnEventLocked(wk.id, ev)
	}
	for _, done := range reg.UnackedDone {
		c.handleTurnDoneLocked(wk.id, done, false)
		workerActive[done.TurnID] = true
	}

	// Clear any stale activeTurnID on issues owned by this worker that were neither
	// reported active, currently dispatching, nor in dispatchedTurns.
	for _, is := range c.issues {
		if is.ownerWorkerID == wk.id && is.activeTurnID != "" && !workerActive[is.activeTurnID] {
			if _, inDispatched := c.dispatchedTurns[is.activeTurnID]; !inDispatched && !c.dispatchingTurns[is.activeTurnID] {
				c.clearActiveTurnLocked(is, is.activeSessionID)
			}
		}
	}

	// Re-send any in-flight start_turn that the worker did not report (unless stop was requested).
	for turnID, disp := range c.dispatchedTurns {
		if disp.workerID != wk.id || workerActive[turnID] {
			continue
		}
		if c.stopRequested[turnID] {
			delete(c.dispatchedTurns, turnID)
			delete(c.stopRequested, turnID)
			if is := c.issues[disp.frame.IssueKey]; is != nil && is.activeTurnID == turnID {
				c.clearActiveTurnLocked(is, disp.frame.LinearSessionID)
			}
			c.streamer.Enqueue(linear.ActivityInput{
				AgentSessionID: disp.frame.LinearSessionID,
				Content:        map[string]any{"type": "response", "body": "Stopped."},
			}, nil)
			continue
		}
		c.logger.Info("resending lost start_turn after reconnect", "worker", wk.id, "issue", disp.frame.IssueKey, "turn_id", turnID, "session", disp.frame.LinearSessionID)
		wk.activeTurns[turnID] = disp.frame.IssueKey
		if is := c.issues[disp.frame.IssueKey]; is != nil {
			is.activeTurnID = turnID
			is.activeSessionID = disp.frame.LinearSessionID
		}
		wk.enqueueLocked(disp.frame)
	}

	// Flush pending stops and pending cleanups queued while this worker was offline.
	if stops := c.pendingStops[wk.id]; len(stops) > 0 {
		for _, st := range stops {
			wk.enqueueLocked(st)
		}
		delete(c.pendingStops, wk.id)
	}
	if cleanups := c.pendingCleanups[wk.id]; len(cleanups) > 0 {
		for _, cl := range cleanups {
			wk.enqueueLocked(cl)
		}
		delete(c.pendingCleanups, wk.id)
	}

	// Schedule once at the end after active counts are fully reconciled.
	c.scheduleLocked()
	return reportedIssues, replayCallbacks
}

func (c *Coordinator) onWorkerDisconnect(workerID string, connGen uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	wk, ok := c.workers[workerID]
	if !ok || wk.connGen != connGen {
		return
	}
	wk.closed = true
	delete(c.workers, workerID)
	c.logger.Info("worker disconnected", "worker", workerID)
}

func (c *Coordinator) reconcileTerminalIssues(issueKeys []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, key := range issueKeys {
		issue, err := c.linear.FetchIssue(ctx, key)
		if err != nil {
			c.logger.Warn("failed to fetch issue during terminal reconciliation", "issue", key, "err", err)
			continue
		}
		if linear.IsTerminalState(issue.State.Type) {
			// Skip cleanup if a Turn is active (e.g. a valid @mention on a Done Issue
			// or a direct-push Turn finishing after a reconnect).
			c.mu.Lock()
			active := c.issues[key] != nil && c.issues[key].activeTurnID != ""
			c.mu.Unlock()
			if active {
				continue
			}
			c.logger.Info("cleaning up issue that became terminal while offline", "issue", key, "state", issue.State.Name)
			c.initiateCleanup(key, true)
			continue
		}
		c.mu.Lock()
		if is := c.issues[key]; is != nil {
			is.assigneeID = issueAssigneeID(issue)
			is.assigneeKnown = true
		}
		c.mu.Unlock()
	}
}

func (c *Coordinator) handleWorkerFrame(workerID string, raw []byte) {
	var env protocol.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		c.logger.Warn("invalid worker frame", "worker", workerID, "err", err)
		return
	}
	switch env.Type {
	case protocol.TypeTurnEvent:
		var ev protocol.TurnEventFrame
		if err := json.Unmarshal(raw, &ev); err != nil {
			c.logger.Warn("failed to decode worker frame", "worker", workerID, "type", env.Type, "err", err)
			return
		}
		c.mu.Lock()
		c.handleTurnEventLocked(workerID, ev)
		c.mu.Unlock()
	case protocol.TypeTurnDone:
		var done protocol.TurnDoneFrame
		if err := json.Unmarshal(raw, &done); err != nil {
			c.logger.Warn("failed to decode worker frame", "worker", workerID, "type", env.Type, "err", err)
			return
		}
		c.mu.Lock()
		c.handleTurnDoneLocked(workerID, done, true)
		c.mu.Unlock()
	case protocol.TypeSteerResult:
		var sr protocol.SteerResultFrame
		if err := json.Unmarshal(raw, &sr); err != nil {
			c.logger.Warn("failed to decode worker frame", "worker", workerID, "type", env.Type, "err", err)
			return
		}
		c.handleSteerResult(sr)
	default:
		c.logger.Warn("unknown frame type from worker", "worker", workerID, "type", env.Type)
	}
}

func (c *Coordinator) handleTurnEventLocked(workerID string, ev protocol.TurnEventFrame) {
	issueKey := c.sessionIndex[ev.LinearSessionID]
	key := turnSeqKey{turnID: ev.TurnID, seq: ev.Seq, isDone: false}
	if posted, seen := c.inflightSeqs[key]; seen {
		c.logger.Debug("ignoring duplicate turn event", "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq, "already_posted", posted)
		if posted {
			c.sendAckLocked(workerID, ev.TurnID, ev.Seq)
		}
		return
	}

	var input linear.ActivityInput
	input.AgentSessionID = ev.LinearSessionID

	switch ev.Kind {
	case protocol.EventThought:
		if ev.Ephemeral {
			if body := strings.TrimSpace(ev.Body); body != "" {
				c.logger.Debug("accepting ephemeral thought", "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq, "body_len", len(body))
				input.Ephemeral = boolPtr(true)
				input.Content = map[string]any{"type": "thought", "body": body}
				c.inflightSeqs[key] = false
				c.streamer.EnqueueIfNotAwaitingInput(input, func() {
					c.ackInflight(workerID, key)
				})
				return
			}
			c.logger.Debug("dropping ephemeral thought", "reason", "empty_body", "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq)
		} else {
			c.logger.Debug("dropping thought event", "reason", "non_ephemeral", "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq)
		}
		// Raw non-ephemeral Harness thoughts and empty bodies are dropped (acked immediately).
		// Already holding c.mu: use sendAckLocked to avoid re-entrant deadlock!
		c.sendAckLocked(workerID, ev.TurnID, ev.Seq)
		return
	case protocol.EventError:
		c.logger.Debug("accepting turn error event", "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq)
		input.Content = map[string]any{"type": "error", "body": ev.Body}
	default:
		// EventActionStart, EventActionEnd, and unknown kinds are intentionally
		// dropped (acked immediately); periodic ephemeral summaries arrive as
		// Ephemeral EventThought frames, and the lead agent posts milestones via
		// `foregent worker activity`.
		// Already holding c.mu: use sendAckLocked to avoid re-entrant deadlock!
		c.logger.Debug("dropping turn event", "reason", "ignored_kind", "kind", ev.Kind, "worker", workerID, "issue", issueKey, "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq)
		c.sendAckLocked(workerID, ev.TurnID, ev.Seq)
		return
	}

	c.inflightSeqs[key] = false
	c.streamer.Enqueue(input, func() {
		c.ackInflight(workerID, key)
	})
}

func (c *Coordinator) handleTurnDoneLocked(workerID string, done protocol.TurnDoneFrame, scheduleNow bool) {
	key := turnSeqKey{turnID: done.TurnID, seq: done.Seq, isDone: true}
	if posted, seen := c.inflightSeqs[key]; seen {
		if posted {
			c.sendAckLocked(workerID, done.TurnID, done.Seq)
		}
		return
	}
	c.inflightSeqs[key] = false

	delete(c.dispatchedTurns, done.TurnID)
	delete(c.dispatchingTurns, done.TurnID)
	delete(c.stopRequested, done.TurnID)
	if wk, ok := c.workers[workerID]; ok {
		delete(wk.activeTurns, done.TurnID)
	}

	issueKey := c.sessionIndex[done.LinearSessionID]
	var is *issueState
	if issueKey != "" {
		is = c.issues[issueKey]
	}

	c.logger.Info("turn completed", "worker", workerID, "issue", issueKey, "turn_id", done.TurnID, "session", done.LinearSessionID, "status", done.Status)

	if is != nil {
		if ss, ok := is.sessions[done.LinearSessionID]; ok && done.HarnessSessionID != "" {
			ss.harnessSessionID = done.HarnessSessionID
		}
	}

	// Convert unanswered steers for this turn into follow-up Turns in creation order,
	// unless the turn was stopped or cleanup is pending.
	var unanswered []*pendingSteer
	for steerID, ps := range c.pendingSteers {
		if ps.turnID == done.TurnID {
			delete(c.pendingSteers, steerID)
			unanswered = append(unanswered, ps)
		}
	}
	sort.Slice(unanswered, func(i, j int) bool { return unanswered[i].order < unanswered[j].order })
	if done.Status != protocol.StatusInterrupted && is != nil && !is.cleanupPending {
		if len(unanswered) > 0 {
			c.logger.Debug("converting unanswered steers to follow-up turns", "worker", workerID, "issue", issueKey, "turn_id", done.TurnID, "session", done.LinearSessionID, "count", len(unanswered))
		}
		for _, ps := range unanswered {
			c.enqueueFollowUpLocked(is, ps.linearSessionID, ps.message)
		}
	}

	ack := func() {
		c.ackInflight(workerID, key)
	}

	switch done.Status {
	case protocol.StatusInterrupted:
		if strings.TrimSpace(done.FinalText) != "" {
			c.streamer.Enqueue(linear.ActivityInput{
				AgentSessionID: done.LinearSessionID,
				Content:        map[string]any{"type": "thought", "body": done.FinalText},
			}, nil)
		}
		c.streamer.Enqueue(linear.ActivityInput{
			AgentSessionID: done.LinearSessionID,
			Content:        map[string]any{"type": "response", "body": "Stopped."},
		}, ack)
	case protocol.StatusFailed:
		errBody := done.Error
		if errBody == "" {
			errBody = "Turn failed."
		}
		c.streamer.Enqueue(linear.ActivityInput{
			AgentSessionID: done.LinearSessionID,
			Content:        map[string]any{"type": "error", "body": errBody},
		}, ack)
	default:
		body := done.FinalText
		if strings.TrimSpace(body) == "" {
			body = "Done."
		}
		c.streamer.EnqueueIfNotAwaitingInput(linear.ActivityInput{
			AgentSessionID: done.LinearSessionID,
			Content:        map[string]any{"type": "response", "body": body},
		}, ack)
	}

	if is != nil && is.activeTurnID == done.TurnID {
		if c.clearActiveTurnLocked(is, done.LinearSessionID) {
			return
		}
	}

	if scheduleNow {
		c.scheduleLocked()
	}
}

// clearActiveTurnLocked releases an Issue's active Turn lock and triggers
// flushAndCleanup if cleanupPending is set. Returns true if cleanup was started.
func (c *Coordinator) clearActiveTurnLocked(is *issueState, sessionID string) bool {
	if is == nil {
		return false
	}
	is.activeTurnID = ""
	is.activeSessionID = ""
	if is.cleanupPending {
		if is.cleanupTimer != nil {
			is.cleanupTimer.Stop()
			is.cleanupTimer = nil
		}
		ik := is.issueKey
		gen := is.cleanupGen
		go c.flushAndCleanup(ik, sessionID, gen)
		return true
	}
	return false
}

func (c *Coordinator) handleSteerResult(sr protocol.SteerResultFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ps, ok := c.pendingSteers[sr.SteerID]
	if !ok {
		return
	}
	c.logger.Debug("received steer result", "issue", ps.issueKey, "turn_id", ps.turnID, "session", ps.linearSessionID, "steer_id", sr.SteerID, "accepted", sr.Accepted)
	delete(c.pendingSteers, sr.SteerID)
	if !sr.Accepted {
		if is := c.issues[ps.issueKey]; is != nil && !is.cleanupPending {
			c.enqueueFollowUpLocked(is, ps.linearSessionID, ps.message)
			c.scheduleLocked()
		}
	}
}

func (c *Coordinator) ackInflight(workerID string, key turnSeqKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Keep posted=true even after enqueueing ack so a socket drop before write still
	// replies with ack without double-posting; cap map growth by clearing posted entries.
	c.inflightSeqs[key] = true
	c.sendAckLocked(workerID, key.turnID, key.seq)
	if len(c.inflightSeqs) > 2048 {
		for k, posted := range c.inflightSeqs {
			if posted && k != key {
				delete(c.inflightSeqs, k)
			}
		}
	}
}

func (c *Coordinator) sendAckLocked(workerID, turnID string, seq int64) bool {
	if wk, ok := c.workers[workerID]; ok {
		return wk.enqueueLocked(protocol.AckFrame{
			Type:   protocol.TypeAck,
			TurnID: turnID,
			Seq:    seq,
		})
	}
	return false
}

func (c *Coordinator) handleLinearWebhook(w http.ResponseWriter, r *http.Request) {
	if c.linearSecret == "" {
		http.Error(w, "linear webhook secret not configured", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, protocol.MaxWSMessageBytes))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	sig := strings.ToLower(strings.TrimSpace(r.Header.Get("Linear-Signature")))
	if !linear.VerifySignature(c.linearSecret, body, sig) {
		c.logger.Warn("rejected linear webhook with invalid signature")
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}
	payload, err := linear.ParseWebhook(body)
	if err != nil {
		c.logger.Warn("rejected linear webhook with invalid JSON", "err", err)
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if !linear.ValidateTimestamp(payload.WebhookTimestamp, time.Now()) {
		c.logger.Warn("rejected linear webhook with stale timestamp", "timestamp", payload.WebhookTimestamp)
		http.Error(w, "stale webhook timestamp", http.StatusBadRequest)
		return
	}

	// Dedupe on BOTH the HMAC signature (prevents replay with forged Linear-Delivery)
	// and Linear-Delivery header (if present).
	sigSeen := c.deduper.SeenBefore("sig:" + sig)
	delivery := r.Header.Get("Linear-Delivery")
	delivSeen := delivery != "" && c.deduper.SeenBefore("deliv:"+delivery)
	if sigSeen || delivSeen {
		c.logger.Debug("ignoring duplicate linear webhook delivery", "type", payload.Type, "action", payload.Action, "delivery", delivery)
		w.WriteHeader(http.StatusOK)
		return
	}

	c.mu.Lock()
	c.lastLinearWebhook = time.Now().UTC()
	c.mu.Unlock()

	go c.processLinearWebhook(payload)
	w.WriteHeader(http.StatusOK)
}

func (c *Coordinator) processLinearWebhook(p *linear.WebhookPayload) {
	switch p.Type {
	case "AgentSessionEvent":
		switch p.Action {
		case "created":
			c.handleSessionCreated(p)
		case "prompted":
			c.handleSessionPrompted(p)
		}
	case "Issue":
		switch p.Action {
		case "update":
			c.handleIssueUpdate(p)
		case "remove":
			if issue, err := p.IssueData(); err == nil && issue.Identifier != "" {
				c.initiateCleanup(issue.Identifier, false)
			}
		}
	case "AppUserNotification":
		if p.Notification != nil && p.Notification.Type == "issueUnassignedFromYou" &&
			p.Notification.Issue != nil && p.Notification.Issue.Identifier != "" {
			c.initiateCleanup(p.Notification.Issue.Identifier, false)
		}
	}
}

func (c *Coordinator) handleSessionCreated(p *linear.WebhookPayload) {
	if p.AgentSession == nil || p.AgentSession.ID == "" || p.AgentSession.Issue == nil {
		c.logger.Warn("ignoring malformed AgentSessionEvent.created webhook")
		return
	}
	sessionID := p.AgentSession.ID
	whIssue := p.AgentSession.Issue
	isMention := p.AgentSession.IsMentionTriggered()
	triggerComment := ""
	if p.AgentSession.Comment != nil {
		triggerComment = p.AgentSession.Comment.Body
	}

	c.postEphemeralThought(sessionID, "Starting...")

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	issue, hydrated := c.hydrateOrFallbackIssue(ctx, whIssue)

	if !isMention && c.linear != nil && linear.IsPreStartedState(issue.State.Type) {
		if target, ok := linear.FirstStartedState(issue.TeamStates); ok {
			if err := c.linear.UpdateIssueState(ctx, issue.ID, target.ID); err != nil {
				c.logger.Warn("failed to move delegated issue to started state", "issue", issue.Identifier, "err", err)
			} else {
				issue.State = target
			}
		}
	}

	tags := ParseIssueTags(issue.Description)

	c.mu.Lock()
	is := c.ensureIssueLocked(issue.Identifier)
	is.issueID = issue.ID
	applyIssueAssigneeLocked(is, issue, hydrated)
	is.gen++ // supersedes any in-flight cleanup generation
	ss := &sessionState{
		linearSessionID: sessionID,
		issueKey:        issue.Identifier,
		delegated:       !isMention,
		createdAt:       time.Now().UTC(),
		cachedIssue:     issue,
		cachedGuidance:  p.Guidance,
		cachedTrigger:   triggerComment,
	}
	is.sessions[sessionID] = ss
	c.sessionIndex[sessionID] = issue.Identifier
	c.recomputePrimarySessionLocked(is)

	repo, baseOverride, matched := ResolveRepo(c.cfg, is.repoName, issue, tags)
	if !matched {
		ss.awaitingRepo = true
		c.mu.Unlock()
		c.logger.Info("linear session awaiting repo selection", "issue", issue.Identifier, "session", sessionID, "mention", isMention)
		c.postRepoElicitation(sessionID)
		return
	}

	c.dispatchInitialTurnLocked(is, ss, repo, baseOverride, issue, tags, p.Guidance, isMention, triggerComment)
	c.mu.Unlock()
}

func (c *Coordinator) dispatchInitialTurnLocked(
	is *issueState,
	ss *sessionState,
	repo config.RepoConfig,
	baseOverride string,
	issue *linear.Issue,
	tags IssueTags,
	guidance []linear.GuidanceItem,
	isMention bool,
	triggerComment string,
) {
	is.repoName = repo.Name
	ss.awaitingRepo = false

	harnessName := c.cfg.ResolveHarness(repo, tags.Harness)
	if !c.isKnownOrAdvertisedHarnessLocked(harnessName) {
		c.postError(ss.linearSessionID, fmt.Sprintf("Unknown Harness %q requested.", harnessName))
		return
	}
	modelName := c.cfg.ResolveModel(repo, harnessName, tags.Model)
	ss.harness = harnessName
	ss.model = modelName

	branchName := is.branchName
	if branchName == "" {
		branchName = issue.BranchName
		if branchName == "" {
			branchName = strings.ToLower(issue.Identifier)
		}
		is.branchName = branchName
	}
	baseBranch := is.baseBranch
	if baseBranch == "" {
		baseBranch = baseOverride
		if baseBranch == "" && issue.Parent != nil && issue.Parent.BranchName != "" {
			baseBranch = issue.Parent.BranchName
		}
		if baseBranch == "" {
			baseBranch = repo.DefaultBranch
		}
		is.baseBranch = baseBranch
	}

	prompt := BuildInitialPrompt(repo, issue, branchName, baseBranch, guidance, isMention, triggerComment)

	c.queued = append(c.queued, &queuedTurn{
		linearSessionID: ss.linearSessionID,
		issueKey:        issue.Identifier,
		isInitial:       true,
		delegated:       ss.delegated,
		prompt:          prompt,
		repo:            repo,
		branchName:      branchName,
		baseBranch:      baseBranch,
		harness:         harnessName,
		model:           modelName,
	})
	c.scheduleLocked()
}

func (c *Coordinator) handleSessionPrompted(p *linear.WebhookPayload) {
	if p.AgentSession == nil || p.AgentSession.ID == "" {
		return
	}
	sessionID := p.AgentSession.ID
	body := ""
	if p.AgentActivity != nil {
		body = strings.TrimSpace(p.AgentActivity.Content.Body)
	}
	isStop := p.AgentActivity.IsStopSignal()

	c.mu.Lock()
	issueKey, known := c.sessionIndex[sessionID]
	if !known {
		// Check startup grace FIRST so normal replies during a restart are never
		// misclassified as stateless Repo selections.
		if time.Since(c.startedAt) < c.startupGrace {
			c.pendingUnknown[sessionID] = append(c.pendingUnknown[sessionID], func() {
				c.handleSessionPrompted(p)
			})
			delay := c.startupGrace - time.Since(c.startedAt)
			c.mu.Unlock()
			c.logger.Debug("holding unknown linear session during startup grace", "session", sessionID)
			time.AfterFunc(delay, func() { c.expireUnknownSession(sessionID, p) })
			return
		}
		// After grace expires, allow exact stateless Repo selection recovery.
		if !isStop && p.AgentSession.Issue != nil {
			if repo, ok := MatchRepoSelection(c.cfg, body); ok {
				c.mu.Unlock()
				c.completeStatelessRepoSelection(p, repo)
				return
			}
		}
		c.mu.Unlock()
		c.logger.Warn("rejected prompt for unknown linear session", "session", sessionID)
		c.postError(sessionID, "Session is not attached to any connected Worker.")
		return
	}

	is := c.issues[issueKey]
	ss := is.sessions[sessionID]

	if isStop {
		stopTurnID := ""
		if is.activeSessionID == sessionID {
			stopTurnID = is.activeTurnID
		}
		c.logger.Info("stop requested for session", "issue", issueKey, "session", sessionID, "turn_id", stopTurnID)
		c.stopSessionLocked(is, sessionID)
		c.mu.Unlock()
		return
	}

	if is.cleanupPending && !c.hasQueuedInitialTurnLocked(sessionID) {
		c.mu.Unlock()
		c.postError(sessionID, "Issue is closing; re-delegate or open a new Session to continue.")
		return
	}

	if ss.awaitingRepo || is.repoName == "" {
		repo, ok := MatchRepoSelection(c.cfg, body)
		if !ok {
			c.mu.Unlock()
			c.postRepoElicitation(sessionID)
			return
		}
		issue := ss.cachedIssue
		if issue == nil && p.AgentSession.Issue != nil {
			issue = webhookIssueToLinear(p.AgentSession.Issue)
		}
		tags := ParseIssueTags(issue.Description)
		c.dispatchInitialTurnLocked(is, ss, repo, tags.BaseBranch, issue, tags, ss.cachedGuidance, !ss.delegated, ss.cachedTrigger)
		c.mu.Unlock()
		return
	}

	// If a previous initial dispatch failed due to an unknown Harness (ss.harness == ""),
	// re-fetch the Issue so the user can fix the [harness=...] tag and retry in-place.
	if ss.harness == "" {
		repo, ok := c.cfg.Repos[is.repoName]
		whIssue := p.AgentSession.Issue
		c.mu.Unlock()
		if !ok {
			c.postRepoElicitation(sessionID)
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		freshIssue, hydrated := c.hydrateOrFallbackIssue(ctx, whIssue)
		cancel()
		tags := ParseIssueTags(freshIssue.Description)
		c.mu.Lock()
		if is2, ok2 := c.issues[issueKey]; ok2 {
			applyIssueAssigneeLocked(is2, freshIssue, hydrated)
			if ss2, ok3 := is2.sessions[sessionID]; ok3 {
				ss2.cachedIssue = freshIssue
				c.dispatchInitialTurnLocked(is2, ss2, repo, tags.BaseBranch, freshIssue, tags, ss2.cachedGuidance, !ss2.delegated, ss2.cachedTrigger)
			}
		}
		c.mu.Unlock()
		return
	}

	actor := ""
	if p.AgentActivity != nil && p.AgentActivity.User != nil {
		actor = p.AgentActivity.User.Name
	} else if p.Actor != nil {
		actor = p.Actor.Name
	}
	msg := FormatWakePrompt([]WakeEvent{{
		Source: "Linear reply",
		Actor:  actor,
		Body:   body,
	}})

	c.deliverMessageToSessionLocked(is, sessionID, msg)
	c.mu.Unlock()
}

func (c *Coordinator) completeStatelessRepoSelection(p *linear.WebhookPayload, repo config.RepoConfig) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	issue, hydrated := c.hydrateOrFallbackIssue(ctx, p.AgentSession.Issue)
	tags := ParseIssueTags(issue.Description)

	c.mu.Lock()
	is := c.ensureIssueLocked(issue.Identifier)
	is.issueID = issue.ID
	applyIssueAssigneeLocked(is, issue, hydrated)
	ss := &sessionState{
		linearSessionID: p.AgentSession.ID,
		issueKey:        issue.Identifier,
		delegated:       !p.AgentSession.IsMentionTriggered(),
		createdAt:       time.Now().UTC(),
		cachedIssue:     issue,
	}
	is.sessions[ss.linearSessionID] = ss
	c.sessionIndex[ss.linearSessionID] = issue.Identifier
	c.recomputePrimarySessionLocked(is)
	c.dispatchInitialTurnLocked(is, ss, repo, tags.BaseBranch, issue, tags, nil, !ss.delegated, "")
	c.mu.Unlock()
}

func (c *Coordinator) expireUnknownSession(sessionID string, lastPayload *linear.WebhookPayload) {
	c.mu.Lock()
	cbs, ok := c.pendingUnknown[sessionID]
	if !ok {
		c.mu.Unlock()
		return
	}
	delete(c.pendingUnknown, sessionID)
	c.mu.Unlock()

	if len(cbs) == 0 {
		return
	}
	// If the grace period expired without a Worker claiming the Session, check if
	// it was a stateless Repo selection reply after a Coordinator restart.
	if lastPayload != nil && lastPayload.AgentSession != nil && lastPayload.AgentSession.Issue != nil &&
		lastPayload.AgentActivity != nil && !lastPayload.AgentActivity.IsStopSignal() {
		if repo, ok := MatchRepoSelection(c.cfg, lastPayload.AgentActivity.Content.Body); ok {
			c.completeStatelessRepoSelection(lastPayload, repo)
			return
		}
	}
	c.logger.Warn("unknown linear session expired waiting for worker reconnect", "session", sessionID)
	c.postError(sessionID, "Timed out waiting for owning Worker to reconnect.")
}

func (c *Coordinator) handleIssueUpdate(p *linear.WebhookPayload) {
	whIssue, err := p.IssueData()
	if err != nil || whIssue.Identifier == "" {
		return
	}

	var viewerID string
	if c.linear != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var verr error
		viewerID, verr = c.linear.ViewerID(ctx)
		cancel()
		if verr != nil {
			c.logger.Warn("failed to fetch linear viewer ID on Issue.update", "issue", whIssue.Identifier, "err", verr)
		}
	}
	isAppActor := viewerID != "" && p.ActorID() == viewerID

	// 1. Terminal state transition (NEVER filtered for own-actor — direct-push sets Done).
	if _, stateChanged := p.UpdatedFrom["stateId"]; stateChanged {
		stateType := ""
		var hydrated *linear.Issue
		if whIssue.State != nil {
			stateType = whIssue.State.Type
		} else if c.linear != nil {
			c.mu.Lock()
			_, tracked := c.issues[whIssue.Identifier]
			c.mu.Unlock()
			if tracked || whIssue.ParentID != "" {
				lookup := whIssue.ID
				if lookup == "" {
					lookup = whIssue.Identifier
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				full, ferr := c.linear.FetchIssue(ctx, lookup)
				cancel()
				if ferr != nil {
					c.logger.Warn("failed to hydrate issue state on Issue.update", "issue", whIssue.Identifier, "err", ferr)
				} else {
					hydrated = full
					stateType = full.State.Type
				}
			}
		}
		if linear.IsTerminalState(stateType) {
			c.initiateCleanup(whIssue.Identifier, isAppActor)
			c.maybeWakeParentOnChildTerminal(whIssue, hydrated)
			return
		}
	}

	// 1b. Track assignee updates so subsequent Turns inherit the latest human assignee.
	if _, assigneeChanged := p.UpdatedFrom["assigneeId"]; assigneeChanged {
		newAssigneeID := strings.TrimSpace(whIssue.AssigneeID)
		if newAssigneeID == "" && whIssue.Assignee != nil {
			newAssigneeID = strings.TrimSpace(whIssue.Assignee.ID)
		}
		c.mu.Lock()
		if is := c.issues[whIssue.Identifier]; is != nil {
			is.assigneeID = newAssigneeID
			is.assigneeKnown = true
		}
		c.mu.Unlock()
	}

	// 2. Title or description edits (ignore own-actor edits to prevent self-wake loops).
	if isAppActor {
		return
	}
	_, titleChanged := p.UpdatedFrom["title"]
	_, descChanged := p.UpdatedFrom["description"]
	if titleChanged || descChanged {
		var parts []string
		if titleChanged {
			parts = append(parts, fmt.Sprintf("Title updated to: %s", whIssue.Title))
		}
		if descChanged {
			parts = append(parts, fmt.Sprintf("Description updated to:\n%s", whIssue.Description))
		}
		actor := ""
		if p.Actor != nil {
			actor = p.Actor.Name
		}
		c.EnqueueDebouncedWake(whIssue.Identifier, WakeEvent{
			Source: "Linear issue_update",
			Event:  "issue updated",
			Actor:  actor,
			Link:   whIssue.URL,
			Body:   "<issue_update>\n" + strings.Join(parts, "\n\n") + "\n</issue_update>",
		})
	}
}

func (c *Coordinator) maybeWakeParentOnChildTerminal(child *linear.WebhookIssue, full *linear.Issue) {
	if child.ParentID == "" && c.linear == nil && full == nil {
		return
	}
	var parentKey, stateName, prURL string
	if child.State != nil {
		stateName = child.State.Name
	}
	if full == nil && c.linear != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		lookup := child.ID
		if lookup == "" {
			lookup = child.Identifier
		}
		if fetched, err := c.linear.FetchIssue(ctx, lookup); err == nil {
			full = fetched
		} else {
			c.logger.Warn("failed to fetch child issue for parent wake", "issue", child.Identifier, "err", err)
		}
		cancel()
	}
	if full != nil {
		if full.Parent != nil {
			parentKey = full.Parent.Identifier
		}
		if full.State.Name != "" {
			stateName = full.State.Name
		}
		for _, att := range full.Attachments {
			if strings.Contains(att.URL, "/pull/") {
				prURL = att.URL
				break
			}
		}
	}
	if parentKey == "" && child.ParentID != "" {
		c.mu.Lock()
		for k, is := range c.issues {
			if is.issueID == child.ParentID {
				parentKey = k
				break
			}
		}
		c.mu.Unlock()
	}
	if parentKey == "" {
		return
	}
	body := fmt.Sprintf("Sub-issue %s reached terminal state: %s.", child.Identifier, stateName)
	if prURL != "" {
		body += fmt.Sprintf("\nLinked PR: %s", prURL)
	}
	c.EnqueueDebouncedWake(parentKey, WakeEvent{
		Source: "Linear sub-issue",
		Event:  fmt.Sprintf("sub-issue %s closed (%s)", child.Identifier, stateName),
		Link:   prURL,
		Body:   body,
	})
}

func (c *Coordinator) deliverDebouncedWake(issueKey string, events []WakeEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	is, ok := c.issues[issueKey]
	if !ok || is.cleanupPending || is.primarySessionID == "" {
		return
	}
	filtered := make([]WakeEvent, 0, len(events))
	for _, ev := range events {
		if ev.RepoGitHub != "" && !c.issueMatchesRepoLocked(is, ev.RepoGitHub) {
			continue
		}
		filtered = append(filtered, ev)
	}
	if len(filtered) == 0 {
		return
	}
	msg := FormatWakePrompt(filtered)
	c.deliverMessageToSessionLocked(is, is.primarySessionID, msg)
}

func (c *Coordinator) hasQueuedInitialTurnLocked(sessionID string) bool {
	for _, qt := range c.queued {
		if qt.isInitial && qt.linearSessionID == sessionID {
			return true
		}
	}
	return false
}

func (c *Coordinator) deliverMessageToSessionLocked(is *issueState, sessionID, message string) {
	if is.activeTurnID != "" && is.activeSessionID == sessionID && !c.stopRequested[is.activeTurnID] {
		wk := c.workers[is.ownerWorkerID]
		if wk != nil {
			steerID := newID("steer")
			c.steerSeq++
			c.pendingSteers[steerID] = &pendingSteer{
				steerID:         steerID,
				order:           c.steerSeq,
				turnID:          is.activeTurnID,
				linearSessionID: sessionID,
				issueKey:        is.issueKey,
				message:         message,
			}
			if wk.enqueueLocked(protocol.SteerTurnFrame{
				Type:            protocol.TypeSteerTurn,
				LinearSessionID: sessionID,
				TurnID:          is.activeTurnID,
				SteerID:         steerID,
				Message:         message,
			}) {
				return
			}
			delete(c.pendingSteers, steerID)
		}
	}
	c.enqueueFollowUpLocked(is, sessionID, message)
	c.scheduleLocked()
}

func (c *Coordinator) enqueueFollowUpLocked(is *issueState, sessionID, message string) {
	ss, ok := is.sessions[sessionID]
	if !ok {
		return
	}
	repo, ok := c.cfg.Repos[is.repoName]
	if !ok {
		return
	}

	// If this Session already has an unstarted initial Turn queued, fold the follow-up
	// message into its prompt instead of enqueueing a second Turn ahead of it.
	for _, existing := range c.queued {
		if existing.isInitial && existing.linearSessionID == sessionID {
			existing.prompt += "\n\n" + message
			return
		}
	}

	// Store rawMessage and resolve prompt + resumeSessionID lazily at dispatch time in
	// scheduleLocked so a reply queued while Turn 1 is still starting resumes Turn 1's
	// Harness Thread instead of repeating the initial prompt.
	qt := &queuedTurn{
		linearSessionID: sessionID,
		issueKey:        is.issueKey,
		isInitial:       false,
		delegated:       ss.delegated,
		rawMessage:      message,
		repo:            repo,
		branchName:      is.branchName,
		baseBranch:      is.baseBranch,
		harness:         ss.harness,
		model:           ss.model,
	}
	// Wake-before-fork: follow-ups ahead of initial turns, FIFO within each tier.
	idx := len(c.queued)
	for i, existing := range c.queued {
		if existing.isInitial {
			idx = i
			break
		}
	}
	c.queued = append(c.queued, nil)
	copy(c.queued[idx+1:], c.queued[idx:])
	c.queued[idx] = qt
}

func (c *Coordinator) stopSessionLocked(is *issueState, sessionID string) {
	// Drop queued turns AND pending steers for this session so stop never triggers a follow-up.
	filtered := c.queued[:0]
	for _, qt := range c.queued {
		if qt.linearSessionID == sessionID {
			continue
		}
		filtered = append(filtered, qt)
	}
	c.queued = filtered

	for steerID, ps := range c.pendingSteers {
		if ps.linearSessionID == sessionID {
			delete(c.pendingSteers, steerID)
		}
	}

	if is.primarySessionID == sessionID {
		c.debouncer.Cancel(is.issueKey)
	}

	if is.activeTurnID != "" && is.activeSessionID == sessionID {
		c.sendOrQueueStopLocked(is.ownerWorkerID, sessionID, is.activeTurnID)
	} else {
		c.streamer.Enqueue(linear.ActivityInput{
			AgentSessionID: sessionID,
			Content:        map[string]any{"type": "response", "body": "Stopped."},
		}, nil)
	}
}

func (c *Coordinator) sendOrQueueStopLocked(workerID, sessionID, turnID string) {
	c.stopRequested[turnID] = true
	frame := protocol.StopTurnFrame{
		Type:            protocol.TypeStopTurn,
		LinearSessionID: sessionID,
		TurnID:          turnID,
	}
	if wk, ok := c.workers[workerID]; ok {
		wk.enqueueLocked(frame)
	} else if workerID != "" {
		c.pendingStops[workerID] = append(c.pendingStops[workerID], frame)
	}
}

func (c *Coordinator) initiateCleanup(issueKey string, deferIfActive bool) {
	c.debouncer.Cancel(issueKey)

	c.mu.Lock()
	is, ok := c.issues[issueKey]
	if !ok {
		c.mu.Unlock()
		return
	}
	is.gen++
	gen := is.gen
	is.cleanupGen = gen

	filtered := c.queued[:0]
	for _, qt := range c.queued {
		if qt.issueKey == issueKey {
			continue
		}
		filtered = append(filtered, qt)
	}
	c.queued = filtered
	for steerID, ps := range c.pendingSteers {
		if ps.issueKey == issueKey {
			delete(c.pendingSteers, steerID)
		}
	}
	is.cleanupPending = true

	if is.activeTurnID != "" {
		if deferIfActive {
			if is.cleanupTimer != nil {
				is.cleanupTimer.Stop()
			}
			is.cleanupTimer = time.AfterFunc(c.cleanupWait, func() {
				c.forceStopForCleanup(issueKey, gen)
			})
			c.mu.Unlock()
			return
		}
		c.sendOrQueueStopLocked(is.ownerWorkerID, is.activeSessionID, is.activeTurnID)
		c.mu.Unlock()
		return
	}

	primarySession := is.primarySessionID
	c.mu.Unlock()

	go c.flushAndCleanup(issueKey, primarySession, gen)
}

func (c *Coordinator) forceStopForCleanup(issueKey string, gen uint64) {
	c.mu.Lock()
	is, ok := c.issues[issueKey]
	if !ok || !is.cleanupPending || is.cleanupGen != gen || is.activeTurnID == "" {
		c.mu.Unlock()
		return
	}
	c.logger.Warn("cleanup grace timer expired; forcing turn stop", "issue", issueKey, "turn_id", is.activeTurnID, "session", is.activeSessionID, "worker", is.ownerWorkerID)
	c.sendOrQueueStopLocked(is.ownerWorkerID, is.activeSessionID, is.activeTurnID)
	c.mu.Unlock()
}

func (c *Coordinator) flushAndCleanup(issueKey, sessionID string, gen uint64) {
	if sessionID != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		c.streamer.Flush(ctx, sessionID)
		cancel()
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	is, ok := c.issues[issueKey]
	if !ok || is.activeTurnID != "" {
		return
	}
	if repo, ok := c.cfg.Repos[is.repoName]; ok && is.ownerWorkerID != "" {
		frame := protocol.CleanupIssueFrame{
			Type:        protocol.TypeCleanupIssue,
			IssueKey:    issueKey,
			RepoGitHub:  repo.GitHub,
			TeardownCmd: repo.TeardownCmd,
		}
		queuedOffline := false
		if wk, ok := c.workers[is.ownerWorkerID]; !ok || !wk.enqueueLocked(frame) {
			c.pendingCleanups[is.ownerWorkerID] = append(c.pendingCleanups[is.ownerWorkerID], frame)
			queuedOffline = true
		}
		c.logger.Info("sending issue cleanup to worker", "issue", issueKey, "worker", is.ownerWorkerID, "queued_offline", queuedOffline)
	}
	// If a newer Session arrived after cleanup was initiated (is.gen != gen), clear
	// cleanupPending and schedule it instead of wiping out the newer Session!
	if is.gen != gen {
		is.cleanupPending = false
		c.scheduleLocked()
		return
	}
	for sid := range is.sessions {
		delete(c.sessionIndex, sid)
	}
	delete(c.issues, issueKey)
	c.scheduleLocked()
}

// scheduleLocked dispatches ready queued turns in wake-before-fork order, skipping
// turns blocked on a busy Issue Worktree, cleanupPending, or offline Worker so
// unrelated Issues are never head-of-line blocked.
func (c *Coordinator) scheduleLocked() {
	var remaining []*queuedTurn
	for _, qt := range c.queued {
		is := c.issues[qt.issueKey]
		if is == nil {
			continue
		}
		if is.cleanupPending || is.activeTurnID != "" {
			remaining = append(remaining, qt)
			continue
		}

		wk, errMsg, waitReason := c.selectWorkerLocked(is, qt)
		if errMsg != "" {
			c.logger.Warn("turn scheduling failed", "issue", qt.issueKey, "session", qt.linearSessionID, "harness", qt.harness, "err", errMsg)
			c.postError(qt.linearSessionID, errMsg)
			continue
		}
		if wk == nil {
			if waitReason != "" && qt.lastWaitReason != waitReason {
				qt.lastWaitReason = waitReason
				c.logger.Debug("turn waiting for worker", "issue", qt.issueKey, "session", qt.linearSessionID, "harness", qt.harness, "reason", waitReason)
				c.postEphemeralThought(qt.linearSessionID, waitReason)
			}
			remaining = append(remaining, qt)
			continue
		}

		turnID := newID("turn")
		is.ownerWorkerID = wk.id
		is.activeTurnID = turnID
		is.activeSessionID = qt.linearSessionID
		wk.activeTurns[turnID] = qt.issueKey
		c.dispatchingTurns[turnID] = true

		// Resolve prompt and resumeSessionID lazily at dispatch time.
		prompt := qt.prompt
		isInitial := qt.isInitial
		resumeID := ""
		if ss := is.sessions[qt.linearSessionID]; ss != nil {
			resumeID = ss.harnessSessionID
			if !qt.isInitial {
				if resumeID == "" && ss.cachedIssue != nil {
					prompt = BuildInitialPrompt(qt.repo, ss.cachedIssue, is.branchName, is.baseBranch, ss.cachedGuidance, !ss.delegated, ss.cachedTrigger) + "\n\n" + qt.rawMessage
					isInitial = true
				} else {
					prompt = qt.rawMessage
				}
			}
		}

		frame := protocol.StartTurnFrame{
			Type:            protocol.TypeStartTurn,
			LinearSessionID: qt.linearSessionID,
			TurnID:          turnID,
			IssueKey:        qt.issueKey,
			IsInitial:       isInitial,
			Delegated:       qt.delegated,
			Prompt:          prompt,
			RepoSpec:        toRepoSpec(qt.repo),
			BranchName:      qt.branchName,
			BaseBranch:      qt.baseBranch,
			Harness:         qt.harness,
			Model:           qt.model,
			ResumeSessionID: resumeID,
		}

		go c.dispatchStartTurn(wk.id, frame)
	}
	c.queued = remaining
}

func (c *Coordinator) dispatchStartTurn(workerID string, frame protocol.StartTurnFrame) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	env := make(map[string]string)
	var linearUID string
	if c.linear != nil {
		tok, tokErr := c.linear.BearerToken(ctx)
		uid, uidErr := c.linear.ViewerID(ctx)
		if tokErr != nil || tok == "" || uidErr != nil || uid == "" {
			errMsg := fmt.Sprintf("Failed to obtain Linear app credentials: tokenErr=%v viewerErr=%v", tokErr, uidErr)
			c.failDispatch(workerID, frame, errMsg)
			return
		}
		linearUID = uid
		env["LINEAR_API_TOKEN"] = "Bearer " + tok
		env["FOREGENT_LINEAR_USER_ID"] = uid
		env["FOREGENT_LINEAR_SESSION_ID"] = frame.LinearSessionID
	}
	if c.githubAuth != nil {
		owner, _, _ := strings.Cut(frame.RepoSpec.GitHub, "/")
		ghTok, tokErr := c.githubAuth.InstallationToken(ctx, owner)
		authorName, authorEmail, idErr := c.githubAuth.GitIdentity(ctx)
		if tokErr != nil || ghTok == "" || idErr != nil || authorName == "" || authorEmail == "" {
			errMsg := fmt.Sprintf("Failed to obtain GitHub App credentials for %s: tokenErr=%v identityErr=%v", owner, tokErr, idErr)
			c.failDispatch(workerID, frame, errMsg)
			return
		}
		env["GITHUB_TOKEN"] = ghTok
		env["GIT_AUTHOR_NAME"] = authorName
		env["GIT_COMMITTER_NAME"] = authorName
		env["GIT_AUTHOR_EMAIL"] = authorEmail
		env["GIT_COMMITTER_EMAIL"] = authorEmail

		if frame.RepoSpec.Dotfiles != nil && frame.RepoSpec.Dotfiles.Repo != "" {
			dfOwner, _, _ := strings.Cut(frame.RepoSpec.Dotfiles.Repo, "/")
			if dfOwner != "" && !strings.EqualFold(dfOwner, owner) {
				dfTok, dfErr := c.githubAuth.InstallationToken(ctx, dfOwner)
				if dfErr != nil {
					c.logger.Warn("failed to obtain GitHub App token for dotfiles owner; cloning without auth",
						"issue", frame.IssueKey, "turn_id", frame.TurnID, "session", frame.LinearSessionID, "worker", workerID,
						"dotfiles_repo", frame.RepoSpec.Dotfiles.Repo, "err", dfErr)
				} else {
					frame.DotfilesToken = dfTok
				}
			}
		}
	}

	c.mu.Lock()
	var assigneeID string
	var assigneeKnown bool
	var issueID, triggerComment string
	var guidance []linear.GuidanceItem
	if is := c.issues[frame.IssueKey]; is != nil {
		assigneeID = is.assigneeID
		assigneeKnown = is.assigneeKnown
		issueID = is.issueID
		if ss := is.sessions[frame.LinearSessionID]; ss != nil {
			guidance = ss.cachedGuidance
			triggerComment = ss.cachedTrigger
		}
	}
	repo := c.cfg.Repos[frame.RepoSpec.Name]
	c.mu.Unlock()

	// If this is a follow-up with no established Harness Thread (e.g. after Coordinator
	// restart following a failed initial Turn), hydrate the Issue here outside c.mu so
	// stopRequested checks below still cancel it cleanly.
	var hydratedIssue *linear.Issue
	var fetchedAssignee bool
	if !frame.IsInitial && frame.ResumeSessionID == "" {
		var hydrated bool
		hydratedIssue, hydrated = c.hydrateOrFallbackIssue(ctx, &linear.WebhookIssue{
			ID:         issueID,
			Identifier: frame.IssueKey,
			BranchName: frame.BranchName,
		})
		frame.Prompt = BuildInitialPrompt(repo, hydratedIssue, frame.BranchName, frame.BaseBranch, guidance, !frame.Delegated, triggerComment) + "\n\n" + frame.Prompt
		frame.IsInitial = true
		if aid := issueAssigneeID(hydratedIssue); hydrated || aid != "" {
			assigneeID = aid
			fetchedAssignee = true
		}
	} else if !assigneeKnown && c.linear != nil {
		// Recover assignee after Coordinator restart when resuming an existing Harness Thread.
		lookup := issueID
		if lookup == "" {
			lookup = frame.IssueKey
		}
		if fetched, err := c.linear.FetchIssue(ctx, lookup); err == nil {
			assigneeID = issueAssigneeID(fetched)
			fetchedAssignee = true
		} else {
			c.logger.Warn("failed to hydrate issue assignee on resumed turn",
				"issue", frame.IssueKey, "turn_id", frame.TurnID, "session", frame.LinearSessionID, "worker", workerID, "err", err)
		}
	}

	if c.linear != nil && assigneeID != "" && assigneeID != linearUID {
		env["FOREGENT_LINEAR_ASSIGNEE_ID"] = assigneeID
	}
	frame.Env = env

	c.mu.Lock()
	delete(c.dispatchingTurns, frame.TurnID)
	is := c.issues[frame.IssueKey]
	if is == nil || is.activeTurnID != frame.TurnID {
		if wk, ok := c.workers[workerID]; ok {
			delete(wk.activeTurns, frame.TurnID)
		}
		delete(c.stopRequested, frame.TurnID)
		c.scheduleLocked()
		c.mu.Unlock()
		return
	}
	if fetchedAssignee && !is.assigneeKnown {
		is.assigneeID = assigneeID
		is.assigneeKnown = true
	}
	if hydratedIssue != nil && hydratedIssue.Title != "" {
		if ss := is.sessions[frame.LinearSessionID]; ss != nil && ss.cachedIssue == nil {
			ss.cachedIssue = hydratedIssue
		}
	}
	if c.stopRequested[frame.TurnID] {
		delete(c.stopRequested, frame.TurnID)
		if wk, ok := c.workers[workerID]; ok {
			delete(wk.activeTurns, frame.TurnID)
		}
		c.streamer.Enqueue(linear.ActivityInput{
			AgentSessionID: frame.LinearSessionID,
			Content:        map[string]any{"type": "response", "body": "Stopped."},
		}, nil)
		if !c.clearActiveTurnLocked(is, frame.LinearSessionID) {
			c.scheduleLocked()
		}
		c.mu.Unlock()
		return
	}
	c.dispatchedTurns[frame.TurnID] = dispatchedTurn{workerID: workerID, frame: frame}
	if wk, ok := c.workers[workerID]; ok {
		// Ensure activeTurns tracks this Turn even if the Worker reconnected during token fetch.
		wk.activeTurns[frame.TurnID] = frame.IssueKey
		if wk.enqueueLocked(frame) {
			c.logger.Info("dispatching turn to worker",
				"worker", workerID,
				"issue", frame.IssueKey,
				"turn_id", frame.TurnID,
				"session", frame.LinearSessionID,
				"harness", frame.Harness,
				"model", frame.Model,
				"is_initial", frame.IsInitial,
				"resumed", frame.ResumeSessionID != "",
			)
		} else {
			c.logger.Warn("worker unavailable after token fetch; turn will resend on reconnect",
				"worker", workerID, "issue", frame.IssueKey, "turn_id", frame.TurnID, "session", frame.LinearSessionID)
		}
	} else {
		c.logger.Warn("worker unavailable after token fetch; turn will resend on reconnect",
			"worker", workerID, "issue", frame.IssueKey, "turn_id", frame.TurnID, "session", frame.LinearSessionID)
	}
	c.mu.Unlock()
}

func (c *Coordinator) failDispatch(workerID string, frame protocol.StartTurnFrame, errMsg string) {
	c.logger.Warn("turn dispatch failed", "worker", workerID, "issue", frame.IssueKey, "turn_id", frame.TurnID, "session", frame.LinearSessionID, "err", errMsg)
	c.mu.Lock()
	delete(c.dispatchingTurns, frame.TurnID)
	delete(c.stopRequested, frame.TurnID)
	if wk, ok := c.workers[workerID]; ok {
		delete(wk.activeTurns, frame.TurnID)
	}
	c.postError(frame.LinearSessionID, errMsg)
	if is := c.issues[frame.IssueKey]; is != nil && is.activeTurnID == frame.TurnID {
		if c.clearActiveTurnLocked(is, frame.LinearSessionID) {
			c.mu.Unlock()
			return
		}
	}
	c.scheduleLocked()
	c.mu.Unlock()
}

func (c *Coordinator) selectWorkerLocked(is *issueState, qt *queuedTurn) (wk *connectedWorker, fatalErr, waitReason string) {
	// Sticky Issue -> Worker affinity.
	if is.ownerWorkerID != "" {
		owner, ok := c.workers[is.ownerWorkerID]
		if !ok {
			return nil, "", "Worker offline; queued until reconnect."
		}
		if _, hasHarness := owner.harnesses[qt.harness]; !hasHarness {
			return nil, fmt.Sprintf("Worker %q owning %s does not have Harness %q installed.", owner.id, is.issueKey, qt.harness), ""
		}
		if owner.freeSlots() <= 0 {
			return nil, "", "Queued — waiting for an available worker slot."
		}
		return owner, "", ""
	}

	// During startup grace, hold unowned @mentions and follow-ups so an offline
	// Worker that already owns the Issue can reconnect before we fork a second Worktree.
	if (!qt.delegated || !qt.isInitial) && time.Since(c.startedAt) < c.startupGrace {
		return nil, "", "Waiting for Workers to finish reconnecting."
	}

	var best *connectedWorker
	for _, candidate := range c.workers {
		if !candidate.hasAllTags(qt.repo.WorkerTags) {
			continue
		}
		if _, ok := candidate.harnesses[qt.harness]; !ok {
			continue
		}
		if candidate.freeSlots() <= 0 {
			continue
		}
		if best == nil || candidate.freeSlots() > best.freeSlots() {
			best = candidate
			continue
		}
		if candidate.freeSlots() == best.freeSlots() {
			_, cCloned := candidate.clonedRepos[qt.repo.GitHub]
			_, bCloned := best.clonedRepos[qt.repo.GitHub]
			if cCloned && !bCloned {
				best = candidate
			}
		}
	}
	if best == nil {
		return nil, "", "Queued — waiting for an available worker slot."
	}
	return best, "", ""
}

func (c *Coordinator) isKnownOrAdvertisedHarnessLocked(name string) bool {
	if knownHarnesses[name] {
		return true
	}
	for _, wk := range c.workers {
		if _, ok := wk.harnesses[name]; ok {
			return true
		}
	}
	return false
}

func (c *Coordinator) hydrateOrFallbackIssue(ctx context.Context, whIssue *linear.WebhookIssue) (*linear.Issue, bool) {
	if c.linear != nil && whIssue != nil {
		lookup := whIssue.ID
		if lookup == "" {
			lookup = whIssue.Identifier
		}
		if fetched, err := c.linear.FetchIssue(ctx, lookup); err == nil {
			return fetched, true
		} else {
			c.logger.Warn("hydrate issue failed; falling back to webhook payload", "issue", whIssue.Identifier, "err", err)
		}
	}
	return webhookIssueToLinear(whIssue), false
}

func applyIssueAssigneeLocked(is *issueState, issue *linear.Issue, hydrated bool) {
	if is == nil {
		return
	}
	if hydrated {
		is.assigneeID = issueAssigneeID(issue)
		is.assigneeKnown = true
		return
	}
	if aid := issueAssigneeID(issue); aid != "" {
		is.assigneeID = aid
		is.assigneeKnown = true
	}
}

func webhookIssueToLinear(wh *linear.WebhookIssue) *linear.Issue {
	if wh == nil {
		return &linear.Issue{}
	}
	iss := &linear.Issue{
		ID:          wh.ID,
		Identifier:  wh.Identifier,
		Title:       wh.Title,
		Description: wh.Description,
		URL:         wh.URL,
		BranchName:  wh.BranchName,
	}
	if wh.State != nil {
		iss.State = linear.WorkflowState{
			ID:   wh.State.ID,
			Name: wh.State.Name,
			Type: wh.State.Type,
		}
	}
	if wh.Assignee != nil && (wh.Assignee.ID != "" || wh.Assignee.Name != "") {
		id := wh.Assignee.ID
		if id == "" {
			id = wh.AssigneeID
		}
		iss.Assignee = &linear.User{
			ID:   id,
			Name: wh.Assignee.Name,
		}
	} else if wh.AssigneeID != "" {
		iss.Assignee = &linear.User{ID: wh.AssigneeID}
	}
	if wh.Team != nil {
		iss.TeamID = wh.Team.ID
		iss.TeamKey = wh.Team.Key
	}
	return iss
}

func issueAssigneeID(issue *linear.Issue) string {
	if issue == nil || issue.Assignee == nil {
		return ""
	}
	return strings.TrimSpace(issue.Assignee.ID)
}

func (c *Coordinator) ensureIssueLocked(issueKey string) *issueState {
	is, ok := c.issues[issueKey]
	if !ok {
		is = &issueState{
			issueKey: issueKey,
			sessions: make(map[string]*sessionState),
		}
		c.issues[issueKey] = is
	}
	return is
}

func (c *Coordinator) recomputePrimarySessionLocked(is *issueState) {
	var bestDelegated *sessionState
	var bestAny *sessionState
	for _, ss := range is.sessions {
		if ss.delegated {
			if bestDelegated == nil || ss.createdAt.After(bestDelegated.createdAt) {
				bestDelegated = ss
			}
		}
		if bestAny == nil || ss.createdAt.After(bestAny.createdAt) {
			bestAny = ss
		}
	}
	if bestDelegated != nil {
		is.primarySessionID = bestDelegated.linearSessionID
	} else if bestAny != nil {
		is.primarySessionID = bestAny.linearSessionID
	}
}

func (c *Coordinator) postEphemeralThought(sessionID, body string) {
	c.streamer.Enqueue(linear.ActivityInput{
		AgentSessionID: sessionID,
		Ephemeral:      boolPtr(true),
		Content:        map[string]any{"type": "thought", "body": body},
	}, nil)
}

func (c *Coordinator) postError(sessionID, body string) {
	c.streamer.Enqueue(linear.ActivityInput{
		AgentSessionID: sessionID,
		Content:        map[string]any{"type": "error", "body": body},
	}, nil)
}

func (c *Coordinator) postRepoElicitation(sessionID string) {
	names := sortedRepoNames(c.cfg)
	options := make([]map[string]string, 0, len(names))
	lines := make([]string, 0, len(names))
	for _, name := range names {
		r := c.cfg.Repos[name]
		options = append(options, map[string]string{"value": name})
		lines = append(lines, fmt.Sprintf("- `%s` (%s)", name, r.GitHub))
	}
	c.streamer.Enqueue(linear.ActivityInput{
		AgentSessionID: sessionID,
		Content: map[string]any{
			"type": "elicitation",
			"body": "Which Repo should this Issue use?\n\n" + strings.Join(lines, "\n"),
		},
		Signal:         "select",
		SignalMetadata: map[string]any{"options": options},
	}, nil)
}

func toRepoSpec(r config.RepoConfig) protocol.RepoSpec {
	spec := protocol.RepoSpec{
		Name:          r.Name,
		GitHub:        r.GitHub,
		DefaultBranch: r.DefaultBranch,
		MergePolicy:   r.MergePolicy,
		SetupCmd:      r.SetupCmd,
		TeardownCmd:   r.TeardownCmd,
	}
	if r.Dotfiles != nil {
		spec.Dotfiles = &protocol.DotfilesSpec{
			Repo: r.Dotfiles.Repo,
			Path: r.Dotfiles.Path,
		}
	}
	return spec
}

func bearerToken(authHeader string) string {
	const prefix = "Bearer "
	if strings.HasPrefix(authHeader, prefix) {
		return strings.TrimSpace(strings.TrimPrefix(authHeader, prefix))
	}
	return ""
}

func toSet(items []string) map[string]struct{} {
	m := make(map[string]struct{}, len(items))
	for _, item := range items {
		m[item] = struct{}{}
	}
	return m
}

func mapKeysSorted(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func formatOptionalTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339)
}

func newID(prefix string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return prefix + "-" + hex.EncodeToString(b[:])
}
