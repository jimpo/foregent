package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/protocol"
)

const (
	maxUnackedEvents = 1024
	maxUnackedBytes  = 1 << 20 // 1 MiB, well under the 4 MiB WS frame limit
	maxTextBodyRunes = 8192
	pingInterval     = 20 * time.Second
	writeTimeout     = 10 * time.Second
)

// Options configures a Worker instance.
type Options struct {
	WorkerID          string
	CoordinatorURL    string
	Token             string
	WorkRoot          string
	Tags              []string
	MaxConcurrentRuns int
	Harnesses         map[string]harness.Harness
	Git               *GitManager
	Logger            *slog.Logger
	Summary           SummaryConfig
}

// Worker connects to the Coordinator over outbound WebSocket, manages local git
// Worktrees and sessions.json, and drives Harness Turns.
type Worker struct {
	opts      Options
	logger    *slog.Logger
	git       *GitManager
	sessions  *SessionStore
	harnesses map[string]harness.Harness

	turnWG sync.WaitGroup

	mu            sync.Mutex
	activeTurns   map[string]*activeTurn   // turn_id -> activeTurn
	activeByIssue map[string]int           // issue_key -> count of live turns
	cleaningIssue map[string]chan struct{} // issue_key -> closed when cleanup finishes
	seenTurns     map[string]struct{}      // recent/active turn_ids for start_turn idempotency
	seenOrder     []string
	unackedEvents []protocol.TurnEventFrame
	unackedBytes  int
	unackedDone   []protocol.TurnDoneFrame
	conn          *connWriter
}

type activeTurn struct {
	turnID          string
	linearSessionID string
	issueKey        string
	startedAt       time.Time
	cancelSetup     context.CancelFunc

	mu      sync.Mutex
	handle  harness.RunHandle
	stopped bool
	seq     int64
}

func (t *activeTurn) nextSeq() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seq++
	return t.seq
}

type connWriter struct {
	ws     *websocket.Conn
	sendCh chan []byte
	cancel context.CancelFunc
	logger *slog.Logger
	closed atomic.Bool
}

// enqueue pushes data to the connection's writer channel. If the channel is full,
// it cancels the connection immediately so reconnect replays unacked frames via register.
func (cw *connWriter) enqueue(data []byte) {
	if cw == nil || cw.closed.Load() {
		return
	}
	select {
	case cw.sendCh <- data:
	default:
		if cw.logger != nil {
			cw.logger.Warn("coordinator send queue full; resetting connection")
		}
		cw.closed.Store(true)
		if cw.cancel != nil {
			cw.cancel()
		}
	}
}

// New creates a Worker, loading <work_root>/sessions.json and restoring any durable
// unacked TurnDone frames (including stale active turns from a prior crash).
func New(opts Options) (*Worker, error) {
	if opts.WorkerID == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "worker"
		}
		opts.WorkerID = host
	}
	if opts.WorkRoot == "" {
		home, _ := os.UserHomeDir()
		opts.WorkRoot = filepath.Join(home, ".foregent")
	}
	if opts.MaxConcurrentRuns <= 0 {
		opts.MaxConcurrentRuns = 3
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.Summary.Interval < 0 {
		return nil, fmt.Errorf("summary interval must not be negative: %v", opts.Summary.Interval)
	}
	if opts.Summary.CLI != "" {
		switch opts.Summary.CLI {
		case "claude", "none":
		default:
			return nil, fmt.Errorf("unsupported summary CLI %q (want %q or %q)", opts.Summary.CLI, "claude", "none")
		}
	}
	opts.Summary = opts.Summary.Effective()
	gm := opts.Git
	if gm == nil {
		gm = NewGitManager(opts.WorkRoot)
		gm.Logger = opts.Logger
	}
	store, unackedDone, err := LoadSessionStore(filepath.Join(opts.WorkRoot, "sessions.json"))
	if err != nil {
		return nil, err
	}
	if len(unackedDone) > 0 {
		opts.Logger.Info("restored unacked turn_done frames on startup", "worker", opts.WorkerID, "count", len(unackedDone))
	}
	harnesses := opts.Harnesses
	if harnesses == nil {
		harnesses = make(map[string]harness.Harness)
	}

	return &Worker{
		opts:          opts,
		logger:        opts.Logger,
		git:           gm,
		sessions:      store,
		harnesses:     harnesses,
		activeTurns:   make(map[string]*activeTurn),
		activeByIssue: make(map[string]int),
		cleaningIssue: make(map[string]chan struct{}),
		seenTurns:     make(map[string]struct{}),
		unackedDone:   unackedDone,
	}, nil
}

// Run connects to the Coordinator and maintains the WebSocket loop until ctx is canceled.
// On cancellation, it stops all active Turns and waits for them to persist TurnDone before returning.
func (w *Worker) Run(ctx context.Context) error {
	backoff := 250 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for {
		if ctx.Err() != nil {
			w.stopAllActiveTurns()
			w.turnWG.Wait()
			return ctx.Err()
		}

		start := time.Now()
		err := w.runOnce(ctx)
		if ctx.Err() != nil {
			w.stopAllActiveTurns()
			w.turnWG.Wait()
			return ctx.Err()
		}
		if time.Since(start) > 15*time.Second {
			backoff = 250 * time.Millisecond
		}
		w.logger.Warn("coordinator connection lost; reconnecting", "err", err, "backoff", backoff)

		select {
		case <-ctx.Done():
			w.stopAllActiveTurns()
			w.turnWG.Wait()
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, maxBackoff)
	}
}

func (w *Worker) runOnce(ctx context.Context) error {
	headers := http.Header{}
	if w.opts.Token != "" {
		headers.Set("Authorization", "Bearer "+w.opts.Token)
	}
	ws, _, err := websocket.Dial(ctx, w.opts.CoordinatorURL, &websocket.DialOptions{
		HTTPHeader: headers,
	})
	if err != nil {
		return fmt.Errorf("dial coordinator: %w", err)
	}
	ws.SetReadLimit(protocol.MaxWSMessageBytes)
	defer ws.CloseNow()

	connCtx, cancelConn := context.WithCancel(ctx)
	defer cancelConn()

	cw := &connWriter{
		ws:     ws,
		sendCh: make(chan []byte, 256),
		cancel: cancelConn,
		logger: w.logger,
	}

	// Atomically snapshot unacked frames AND attach w.conn under one lock so no
	// TurnEvent/TurnDone emitted concurrently can fall between register and sendCh.
	regBytes, err := w.snapshotRegisterAndAttach(cw)
	if err != nil {
		return err
	}
	defer func() {
		cw.closed.Store(true)
		w.mu.Lock()
		if w.conn == cw {
			w.conn = nil
		}
		w.mu.Unlock()
	}()

	// Write register synchronously FIRST, then start the writer goroutine to drain
	// frames queued since snapshot.
	writeCtx, cancelWrite := context.WithTimeout(connCtx, writeTimeout)
	err = ws.Write(writeCtx, websocket.MessageText, regBytes)
	cancelWrite()
	if err != nil {
		return fmt.Errorf("write register: %w", err)
	}
	w.logger.Info("connected to coordinator", "worker", w.opts.WorkerID, "coordinator", w.opts.CoordinatorURL)

	writeErrCh := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(pingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-connCtx.Done():
				writeErrCh <- nil
				return
			case data := <-cw.sendCh:
				wctx, cancel := context.WithTimeout(connCtx, writeTimeout)
				err := ws.Write(wctx, websocket.MessageText, data)
				cancel()
				if err != nil {
					writeErrCh <- err
					cancelConn()
					return
				}
			case <-ticker.C:
				pctx, cancel := context.WithTimeout(connCtx, writeTimeout)
				err := ws.Ping(pctx)
				cancel()
				if err != nil {
					writeErrCh <- err
					cancelConn()
					return
				}
			}
		}
	}()

	for {
		_, data, err := ws.Read(connCtx)
		if err != nil {
			cancelConn()
			<-writeErrCh
			return err
		}
		w.handleFrame(ctx, data)
	}
}

func (w *Worker) snapshotRegisterAndAttach(cw *connWriter) ([]byte, error) {
	harnessNames := make([]string, 0, len(w.harnesses))
	for name := range w.harnesses {
		harnessNames = append(harnessNames, name)
	}
	sort.Strings(harnessNames)
	cloned := w.git.ClonedRepos()

	w.mu.Lock()
	sessions := w.sessions.All()
	unackedEv := make([]protocol.TurnEventFrame, len(w.unackedEvents))
	copy(unackedEv, w.unackedEvents)
	unackedDone := make([]protocol.TurnDoneFrame, len(w.unackedDone))
	copy(unackedDone, w.unackedDone)
	w.conn = cw
	w.mu.Unlock()

	reg := protocol.RegisterFrame{
		Type:              protocol.TypeRegister,
		WorkerID:          w.opts.WorkerID,
		Tags:              w.opts.Tags,
		MaxConcurrentRuns: w.opts.MaxConcurrentRuns,
		Harnesses:         harnessNames,
		ClonedRepos:       cloned,
		Sessions:          sessions,
		UnackedEvents:     unackedEv,
		UnackedDone:       unackedDone,
	}
	return protocol.MarshalFrame(reg)
}

func (w *Worker) handleFrame(ctx context.Context, raw []byte) {
	var env protocol.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		w.logger.Warn("invalid coordinator frame", "err", err)
		return
	}
	switch env.Type {
	case protocol.TypeAck:
		var f protocol.AckFrame
		if err := json.Unmarshal(raw, &f); err != nil {
			w.logger.Warn("failed to decode coordinator frame", "type", env.Type, "err", err)
		} else {
			w.handleAck(f)
		}
	case protocol.TypeStartTurn:
		var f protocol.StartTurnFrame
		if err := json.Unmarshal(raw, &f); err != nil {
			w.logger.Warn("failed to decode coordinator frame", "type", env.Type, "err", err)
		} else {
			w.handleStartTurn(ctx, f)
		}
	case protocol.TypeSteerTurn:
		var f protocol.SteerTurnFrame
		if err := json.Unmarshal(raw, &f); err != nil {
			w.logger.Warn("failed to decode coordinator frame", "type", env.Type, "err", err)
		} else {
			go w.handleSteerTurn(ctx, f)
		}
	case protocol.TypeStopTurn:
		var f protocol.StopTurnFrame
		if err := json.Unmarshal(raw, &f); err != nil {
			w.logger.Warn("failed to decode coordinator frame", "type", env.Type, "err", err)
		} else {
			go w.handleStopTurn(ctx, f)
		}
	case protocol.TypeCleanupIssue:
		var f protocol.CleanupIssueFrame
		if err := json.Unmarshal(raw, &f); err != nil {
			w.logger.Warn("failed to decode coordinator frame", "type", env.Type, "err", err)
		} else {
			// Reserve cleanup synchronously under w.mu before launching the goroutine so
			// a subsequent start_turn frame waits until cleanup completes.
			w.startCleanupIssue(ctx, f)
		}
	default:
		w.logger.Warn("unknown frame type from coordinator", "type", env.Type)
	}
}

func (w *Worker) handleAck(f protocol.AckFrame) {
	w.mu.Lock()
	evOut := w.unackedEvents[:0]
	for _, ev := range w.unackedEvents {
		if ev.TurnID == f.TurnID && ev.Seq == f.Seq {
			w.unackedBytes -= eventSize(ev)
			continue
		}
		evOut = append(evOut, ev)
	}
	w.unackedEvents = evOut
	if w.unackedBytes < 0 {
		w.unackedBytes = 0
	}

	doneOut := w.unackedDone[:0]
	removedDone := false
	for _, d := range w.unackedDone {
		if d.TurnID == f.TurnID && d.Seq == f.Seq {
			removedDone = true
			continue
		}
		doneOut = append(doneOut, d)
	}
	w.unackedDone = doneOut
	w.mu.Unlock()

	if removedDone {
		if err := w.sessions.AckTurnDone(f.TurnID, f.Seq); err != nil {
			w.logger.Warn("failed to persist turn_done ack", "turn_id", f.TurnID, "seq", f.Seq, "err", err)
		}
	}
}

func (w *Worker) handleStartTurn(ctx context.Context, f protocol.StartTurnFrame) {
	w.mu.Lock()
	if _, dup := w.seenTurns[f.TurnID]; dup {
		w.mu.Unlock()
		w.logger.Info("ignoring duplicate start_turn", "issue", f.IssueKey, "turn_id", f.TurnID, "session", f.LinearSessionID)
		return
	}
	w.recordSeenTurnLocked(f.TurnID)

	turnCtx, cancelSetup := context.WithCancel(ctx)
	at := &activeTurn{
		turnID:          f.TurnID,
		linearSessionID: f.LinearSessionID,
		issueKey:        f.IssueKey,
		startedAt:       time.Now(),
		cancelSetup:     cancelSetup,
	}
	w.activeTurns[f.TurnID] = at
	w.activeByIssue[f.IssueKey]++
	w.turnWG.Add(1)
	w.mu.Unlock()

	go w.executeTurn(turnCtx, at, f)
}

func (w *Worker) recordSeenTurnLocked(turnID string) {
	w.seenTurns[turnID] = struct{}{}
	w.seenOrder = append(w.seenOrder, turnID)
	if len(w.seenOrder) > 512 {
		evict := w.seenOrder[0]
		w.seenOrder = w.seenOrder[1:]
		delete(w.seenTurns, evict)
	}
}

func (w *Worker) executeTurn(turnCtx context.Context, at *activeTurn, f protocol.StartTurnFrame) {
	defer w.turnWG.Done()
	defer func() {
		at.cancelSetup()
		w.mu.Lock()
		delete(w.activeTurns, at.turnID)
		w.activeByIssue[at.issueKey]--
		if w.activeByIssue[at.issueKey] <= 0 {
			delete(w.activeByIssue, at.issueKey)
		}
		w.mu.Unlock()
	}()

	// Build full SessionInfo up front so even a stop during cleanup wait persists complete metadata.
	sess, existed := w.sessions.Get(f.LinearSessionID)
	if !existed {
		sess = protocol.SessionInfo{
			LinearSessionID: f.LinearSessionID,
			IssueKey:        f.IssueKey,
			Repo:            f.RepoSpec.Name,
			Harness:         f.Harness,
			Model:           f.Model,
			BranchName:      f.BranchName,
			BaseBranch:      f.BaseBranch,
			Delegated:       f.Delegated,
			CreatedAt:       time.Now().UTC(),
		}
	}
	if f.Model != "" {
		sess.Model = f.Model
	}
	if f.BranchName != "" {
		sess.BranchName = f.BranchName
	}
	if f.BaseBranch != "" {
		sess.BaseBranch = f.BaseBranch
	}
	if f.ResumeSessionID != "" && sess.HarnessSessionID == "" {
		sess.HarnessSessionID = f.ResumeSessionID
	}

	turnLogger := w.logger.With("issue", f.IssueKey, "turn_id", f.TurnID, "session", f.LinearSessionID)
	resumed := f.ResumeSessionID != "" || sess.HarnessSessionID != ""
	turnLogger.Info("turn started",
		"harness", f.Harness,
		"model", f.Model,
		"repo", f.RepoSpec.GitHub,
		"resumed", resumed,
	)

	// Wait for any in-flight cleanup_issue on the same Issue to complete BEFORE
	// touching sessions.json or the Worktree.
	for {
		w.mu.Lock()
		ch := w.cleaningIssue[f.IssueKey]
		w.mu.Unlock()
		if ch == nil {
			break
		}
		turnLogger.Debug("waiting for issue cleanup before starting turn")
		select {
		case <-ch:
		case <-turnCtx.Done():
			w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
			return
		}
	}

	sess.ActiveTurnID = f.TurnID
	if err := w.sessions.Upsert(sess); err != nil {
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("persist session: %v", err))
		return
	}

	h, ok := w.harnesses[f.Harness]
	if !ok {
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("harness %q not available on worker %q", f.Harness, w.opts.WorkerID))
		return
	}

	ghToken := f.Env["GITHUB_TOKEN"]
	dotfilesToken := f.DotfilesToken
	if dotfilesToken == "" && f.RepoSpec.Dotfiles != nil && sameGitHubOwner(f.RepoSpec.GitHub, f.RepoSpec.Dotfiles.Repo) {
		dotfilesToken = ghToken
	}

	setupOK := w.sessions.IsWorktreeSetupOK(f.RepoSpec.GitHub, f.IssueKey)
	wtDir, freshSetup, err := w.git.EnsureWorktree(turnCtx, f.RepoSpec, f.IssueKey, f.BranchName, f.BaseBranch, setupOK, ghToken, dotfilesToken)
	if err != nil {
		if at.isStopped() || errors.Is(err, context.Canceled) || turnCtx.Err() != nil {
			w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
			return
		}
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("worktree setup: %v", err))
		return
	}
	if freshSetup {
		if err := w.sessions.MarkWorktreeSetupOK(f.RepoSpec.GitHub, f.IssueKey, true); err != nil {
			turnLogger.Warn("failed to persist worktree setup state", "repo", f.RepoSpec.GitHub, "err", err)
		}
	}

	if at.isStopped() || turnCtx.Err() != nil {
		w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
		return
	}

	rawLogPath := filepath.Join(w.opts.WorkRoot, "logs", f.IssueKey, f.TurnID+".jsonl")
	if err := os.MkdirAll(filepath.Dir(rawLogPath), 0o755); err != nil {
		turnLogger.Warn("failed to create harness log directory", "path", rawLogPath, "err", err)
	}

	makeEvent := func(kind, toolName, toolCallID, param, body string) protocol.TurnEventFrame {
		return protocol.TurnEventFrame{
			Type:            protocol.TypeTurnEvent,
			LinearSessionID: f.LinearSessionID,
			TurnID:          f.TurnID,
			Seq:             at.nextSeq(),
			Kind:            kind,
			ToolName:        toolName,
			ToolCallID:      toolCallID,
			Parameter:       param,
			Body:            body,
		}
	}
	makeEventEphemeralThought := func(body string) protocol.TurnEventFrame {
		return protocol.TurnEventFrame{
			Type:            protocol.TypeTurnEvent,
			LinearSessionID: f.LinearSessionID,
			TurnID:          f.TurnID,
			Seq:             at.nextSeq(),
			Kind:            protocol.EventThought,
			Ephemeral:       true,
			Body:            body,
		}
	}

	sum := newTurnSummarizer(turnCtx, w.opts.Summary, turnLogger, func(body string) {
		w.sendTurnEvent(makeEventEphemeralThought(body))
	})
	defer sum.Stop()

	// Worker-side 1-behind assistant text buffer (ARCHITECTURE.md §5.3).
	var textMu sync.Mutex
	var pendingText string

	flushPendingText := func() {
		if pendingText == "" {
			return
		}
		body := harness.Truncate(pendingText, maxTextBodyRunes)
		pendingText = ""
		w.sendTurnEvent(makeEvent(protocol.EventThought, "", "", "", body))
	}

	emit := func(ev harness.NormalizedEvent) {
		sum.Record(ev)

		textMu.Lock()
		defer textMu.Unlock()

		switch ev.Kind {
		case harness.EventText:
			if ev.Body == "" {
				return
			}
			flushPendingText()
			pendingText = ev.Body
		case harness.EventThought:
			flushPendingText()
			if ev.Body == "" {
				return
			}
			w.sendTurnEvent(makeEvent(protocol.EventThought, "", "", "", harness.Truncate(ev.Body, maxTextBodyRunes)))
		case harness.EventActionStart:
			flushPendingText()
			w.sendTurnEvent(makeEvent(
				protocol.EventActionStart,
				ev.ToolName,
				ev.ToolCallID,
				harness.Truncate(ev.Parameter, harness.DefaultOutputLimit),
				"",
			))
		case harness.EventActionEnd:
			flushPendingText()
			w.sendTurnEvent(makeEvent(
				protocol.EventActionEnd,
				ev.ToolName,
				ev.ToolCallID,
				harness.Truncate(ev.Parameter, harness.DefaultOutputLimit),
				harness.Truncate(ev.Body, harness.DefaultOutputLimit),
			))
		case harness.EventError:
			flushPendingText()
			w.sendTurnEvent(makeEvent(protocol.EventError, "", "", "", harness.Truncate(ev.Body, maxTextBodyRunes)))
		}
	}

	resumeID := f.ResumeSessionID
	if resumeID == "" {
		resumeID = sess.HarnessSessionID
	}

	harnessEnv := make(map[string]string, len(f.Env)+5)
	for k, v := range f.Env {
		harnessEnv[k] = v
	}
	ensureSelfOnPath(harnessEnv)
	if ghToken != "" {
		appendGitHubAuthConfig(harnessEnv, ghToken)
		if harnessEnv["GIT_TERMINAL_PROMPT"] == "" {
			harnessEnv["GIT_TERMINAL_PROMPT"] = "0"
		}
	}

	handle, err := h.Start(turnCtx, harness.RunRequest{
		WorkDir:         wtDir,
		Prompt:          f.Prompt,
		Model:           f.Model,
		ResumeSessionID: resumeID,
		Env:             harnessEnv,
		RawLogPath:      rawLogPath,
		Logger:          turnLogger.With("harness", f.Harness),
	}, emit)
	if err != nil {
		if at.isStopped() || errors.Is(err, context.Canceled) || turnCtx.Err() != nil {
			w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
			return
		}
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("start harness %s: %v", f.Harness, err))
		return
	}

	sum.Start()

	at.mu.Lock()
	at.handle = handle
	alreadyStopped := at.stopped
	at.mu.Unlock()
	if alreadyStopped {
		turnLogger.Debug("turn was stopped during startup; stopping harness handle")
		if err := handle.Stop(context.Background()); err != nil {
			turnLogger.Warn("failed to stop harness handle after startup stop", "err", err)
		}
	}

	res, waitErr := handle.Wait()
	sum.Stop()
	if res.HarnessSessionID != "" {
		sess.HarnessSessionID = res.HarnessSessionID
	}

	textMu.Lock()
	finalText := res.FinalText
	if finalText == "" {
		finalText = pendingText
		pendingText = ""
	} else if pendingText != "" && pendingText != finalText {
		flushPendingText()
	} else {
		pendingText = ""
	}
	textMu.Unlock()

	finalText = harness.Truncate(finalText, maxTextBodyRunes)

	if at.isStopped() || res.Interrupted {
		w.finishTurn(at, sess, protocol.StatusInterrupted, finalText, "")
		return
	}
	if waitErr != nil {
		w.finishTurn(at, sess, protocol.StatusFailed, finalText, harness.Truncate(waitErr.Error(), maxTextBodyRunes))
		return
	}
	w.finishTurn(at, sess, protocol.StatusCompleted, finalText, "")
}

func (w *Worker) finishTurn(at *activeTurn, sess protocol.SessionInfo, status, finalText, errMsg string) {
	done := protocol.TurnDoneFrame{
		Type:             protocol.TypeTurnDone,
		LinearSessionID:  at.linearSessionID,
		TurnID:           at.turnID,
		Seq:              at.nextSeq(),
		HarnessSessionID: sess.HarnessSessionID,
		Status:           status,
		FinalText:        finalText,
		Error:            errMsg,
	}
	// Atomically clear ActiveTurnID and persist TurnDone in sessions.json BEFORE sending.
	if err := w.sessions.CompleteTurn(sess, done); err != nil {
		w.logger.Warn("failed to persist turn completion", "issue", at.issueKey, "turn_id", at.turnID, "session", at.linearSessionID, "err", err)
	}
	logArgs := []any{
		"issue", at.issueKey,
		"turn_id", at.turnID,
		"session", at.linearSessionID,
		"harness", sess.Harness,
		"status", status,
		"duration", time.Since(at.startedAt).Round(time.Millisecond),
	}
	if errMsg != "" {
		logArgs = append(logArgs, "err", harness.Truncate(errMsg, 200))
	}
	w.logger.Info("turn completed", logArgs...)
	w.sendTurnDone(done)
}

func (w *Worker) handleSteerTurn(ctx context.Context, f protocol.SteerTurnFrame) {
	w.mu.Lock()
	at := w.activeTurns[f.TurnID]
	w.mu.Unlock()

	accepted := false
	var issueKey string
	var steerErr error
	if at != nil {
		issueKey = at.issueKey
		at.mu.Lock()
		h := at.handle
		stopped := at.stopped
		at.mu.Unlock()
		if h != nil && !stopped {
			if steerErr = h.Steer(ctx, f.Message); steerErr == nil {
				accepted = true
			}
		}
	}

	debugArgs := []any{
		"issue", issueKey,
		"turn_id", f.TurnID,
		"session", f.LinearSessionID,
		"steer_id", f.SteerID,
		"accepted", accepted,
	}
	if steerErr != nil {
		debugArgs = append(debugArgs, "err", steerErr)
	}
	w.logger.Debug("handled steer_turn", debugArgs...)

	res := protocol.SteerResultFrame{
		Type:            protocol.TypeSteerResult,
		LinearSessionID: f.LinearSessionID,
		TurnID:          f.TurnID,
		SteerID:         f.SteerID,
		Accepted:        accepted,
	}
	data, err := protocol.MarshalFrame(res)
	if err != nil {
		w.logger.Warn("failed to marshal steer_result frame", "issue", issueKey, "turn_id", f.TurnID, "session", f.LinearSessionID, "steer_id", f.SteerID, "err", err)
		return
	}
	w.mu.Lock()
	cw := w.conn
	w.mu.Unlock()
	cw.enqueue(data)
}

func (w *Worker) handleStopTurn(ctx context.Context, f protocol.StopTurnFrame) {
	w.mu.Lock()
	at := w.activeTurns[f.TurnID]
	w.mu.Unlock()
	if at == nil {
		w.logger.Debug("ignoring stop_turn for unknown or finished turn", "turn_id", f.TurnID, "session", f.LinearSessionID)
		return
	}

	w.logger.Info("stopping active turn", "issue", at.issueKey, "turn_id", f.TurnID, "session", f.LinearSessionID)

	at.mu.Lock()
	at.stopped = true
	h := at.handle
	at.mu.Unlock()

	at.cancelSetup()
	if h != nil {
		if err := h.Stop(ctx); err != nil {
			w.logger.Warn("failed to stop harness handle", "issue", at.issueKey, "turn_id", f.TurnID, "session", f.LinearSessionID, "err", err)
		}
	}
}

func (w *Worker) startCleanupIssue(ctx context.Context, f protocol.CleanupIssueFrame) {
	w.mu.Lock()
	if w.activeByIssue[f.IssueKey] > 0 {
		active := w.activeByIssue[f.IssueKey]
		w.mu.Unlock()
		w.logger.Warn("refusing cleanup_issue while turn is active", "issue", f.IssueKey, "repo", f.RepoGitHub, "active_turns", active)
		return
	}
	if _, alreadyCleaning := w.cleaningIssue[f.IssueKey]; alreadyCleaning {
		w.mu.Unlock()
		w.logger.Debug("cleanup_issue already in progress", "issue", f.IssueKey, "repo", f.RepoGitHub)
		return
	}
	done := make(chan struct{})
	w.cleaningIssue[f.IssueKey] = done
	w.mu.Unlock()

	go func() {
		defer func() {
			w.mu.Lock()
			delete(w.cleaningIssue, f.IssueKey)
			close(done)
			w.mu.Unlock()
		}()
		cleanupOK := true
		if err := w.git.CleanupWorktree(ctx, f.RepoGitHub, f.IssueKey, f.TeardownCmd); err != nil {
			cleanupOK = false
			w.logger.Warn("cleanup worktree failed", "issue", f.IssueKey, "repo", f.RepoGitHub, "err", err)
		}
		if err := w.sessions.DeleteByIssue(f.RepoGitHub, f.IssueKey); err != nil {
			cleanupOK = false
			w.logger.Warn("delete session metadata failed", "issue", f.IssueKey, "repo", f.RepoGitHub, "err", err)
		}
		if cleanupOK {
			w.logger.Info("cleaned up issue worktree", "issue", f.IssueKey, "repo", f.RepoGitHub)
		}
	}()
}

func (w *Worker) sendTurnEvent(ev protocol.TurnEventFrame) {
	data, err := protocol.MarshalFrame(ev)
	if err != nil {
		w.logger.Warn("failed to marshal turn_event frame", "turn_id", ev.TurnID, "session", ev.LinearSessionID, "seq", ev.Seq, "err", err)
		return
	}
	sz := eventSize(ev)
	w.mu.Lock()
	for len(w.unackedEvents) >= maxUnackedEvents || (w.unackedBytes+sz > maxUnackedBytes && len(w.unackedEvents) > 0) {
		w.dropLowPriorityUnackedLocked()
	}
	w.unackedEvents = append(w.unackedEvents, ev)
	w.unackedBytes += sz
	cw := w.conn
	w.mu.Unlock()
	cw.enqueue(data)
}

func (w *Worker) dropLowPriorityUnackedLocked() {
	for i, ev := range w.unackedEvents {
		if ev.Kind == protocol.EventThought || ev.Kind == protocol.EventActionStart {
			w.unackedBytes -= eventSize(ev)
			w.unackedEvents = append(w.unackedEvents[:i], w.unackedEvents[i+1:]...)
			w.logger.Debug("dropping unacked turn event due to buffer limit",
				"turn_id", ev.TurnID,
				"session", ev.LinearSessionID,
				"seq", ev.Seq,
				"kind", ev.Kind,
				"unacked_count", len(w.unackedEvents),
				"unacked_bytes", w.unackedBytes,
			)
			return
		}
	}
	if len(w.unackedEvents) > 0 {
		dropped := w.unackedEvents[0]
		w.unackedBytes -= eventSize(dropped)
		w.unackedEvents = w.unackedEvents[1:]
		w.logger.Debug("dropping unacked turn event due to buffer limit",
			"turn_id", dropped.TurnID,
			"session", dropped.LinearSessionID,
			"seq", dropped.Seq,
			"kind", dropped.Kind,
			"unacked_count", len(w.unackedEvents),
			"unacked_bytes", w.unackedBytes,
		)
	}
}

func eventSize(ev protocol.TurnEventFrame) int {
	return len(ev.Body) + len(ev.Parameter) + len(ev.ToolName) + len(ev.ToolCallID) + 128
}

func (w *Worker) sendTurnDone(done protocol.TurnDoneFrame) {
	data, err := protocol.MarshalFrame(done)
	if err != nil {
		w.logger.Warn("failed to marshal turn_done frame", "turn_id", done.TurnID, "session", done.LinearSessionID, "seq", done.Seq, "err", err)
		return
	}
	w.mu.Lock()
	w.unackedDone = append(w.unackedDone, done)
	cw := w.conn
	w.mu.Unlock()
	cw.enqueue(data)
}

func (w *Worker) stopAllActiveTurns() {
	w.mu.Lock()
	turns := make([]*activeTurn, 0, len(w.activeTurns))
	for _, at := range w.activeTurns {
		turns = append(turns, at)
	}
	w.mu.Unlock()

	var wg sync.WaitGroup
	for _, at := range turns {
		at.mu.Lock()
		at.stopped = true
		h := at.handle
		at.mu.Unlock()
		at.cancelSetup()
		if h != nil {
			wg.Add(1)
			go func(handle harness.RunHandle) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				_ = handle.Stop(ctx)
			}(h)
		}
	}
	wg.Wait()
}

func (t *activeTurn) isStopped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}

func sameGitHubOwner(slugA, slugB string) bool {
	ownerA, _, _ := strings.Cut(slugA, "/")
	ownerB, _, _ := strings.Cut(slugB, "/")
	return ownerA != "" && strings.EqualFold(ownerA, ownerB)
}

// ensureSelfOnPath ensures the directory containing the running foregent binary
// is on PATH for spawned Harnesses so agents can always invoke `foregent worker activity`.
func ensureSelfOnPath(env map[string]string) {
	exe, err := os.Executable()
	if err != nil || exe == "" {
		return
	}
	prependPathDir(env, filepath.Dir(exe))
}

func prependPathDir(env map[string]string, dir string) {
	dir = filepath.Clean(dir)
	if dir == "" || dir == "." {
		return
	}
	cur, hasOverride := env["PATH"]
	if !hasOverride {
		cur = os.Getenv("PATH")
	}
	for _, entry := range filepath.SplitList(cur) {
		if entry != "" && filepath.Clean(entry) == dir {
			return
		}
	}
	if cur == "" {
		env["PATH"] = dir
		return
	}
	env["PATH"] = dir + string(os.PathListSeparator) + cur
}
