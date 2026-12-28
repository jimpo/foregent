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
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/jimpo/foregent/internal/harness"
	"github.com/jimpo/foregent/internal/protocol"
)

const (
	maxUnackedEvents = 1024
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
	GitHubToken       string
	Harnesses         map[string]harness.Harness
	Git               *GitManager
	Logger            *slog.Logger
}

// Worker connects to the Coordinator over outbound WebSocket, manages local git
// Worktrees and sessions.json, and drives Harness Turns.
type Worker struct {
	opts      Options
	logger    *slog.Logger
	git       *GitManager
	sessions  *SessionStore
	harnesses map[string]harness.Harness

	mu            sync.Mutex
	activeTurns   map[string]*activeTurn // turn_id -> activeTurn
	activeByIssue map[string]int         // issue_key -> count of live turns
	seenTurns     map[string]struct{}    // recent/active turn_ids for start_turn idempotency
	seenOrder     []string
	unackedEvents []protocol.TurnEventFrame
	unackedDone   []protocol.TurnDoneFrame
	conn          *connWriter
}

type activeTurn struct {
	turnID          string
	linearSessionID string
	issueKey        string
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
	closed atomic.Bool
}

func (cw *connWriter) enqueue(data []byte) bool {
	if cw == nil || cw.closed.Load() {
		return false
	}
	select {
	case cw.sendCh <- data:
		return true
	default:
		return false
	}
}

// New creates a Worker, loading <work_root>/sessions.json and converting any stale
// active Turn markers from a prior crashed Worker into unacked failed TurnDone frames.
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
	gm := opts.Git
	if gm == nil {
		gm = NewGitManager(opts.WorkRoot, opts.GitHubToken)
	}
	store, stale, err := LoadSessionStore(filepath.Join(opts.WorkRoot, "sessions.json"))
	if err != nil {
		return nil, err
	}
	harnesses := opts.Harnesses
	if harnesses == nil {
		harnesses = make(map[string]harness.Harness)
	}

	w := &Worker{
		opts:          opts,
		logger:        opts.Logger,
		git:           gm,
		sessions:      store,
		harnesses:     harnesses,
		activeTurns:   make(map[string]*activeTurn),
		activeByIssue: make(map[string]int),
		seenTurns:     make(map[string]struct{}),
	}

	for _, s := range stale {
		w.unackedDone = append(w.unackedDone, protocol.TurnDoneFrame{
			Type:             protocol.TypeTurnDone,
			LinearSessionID:  s.LinearSessionID,
			TurnID:           s.ActiveTurnID,
			Seq:              1,
			HarnessSessionID: s.HarnessSessionID,
			Status:           protocol.StatusFailed,
			Error:            "worker restarted while turn was active",
		})
	}
	return w, nil
}

// Run connects to the Coordinator and maintains the WebSocket loop until ctx is canceled.
func (w *Worker) Run(ctx context.Context) error {
	backoff := 250 * time.Millisecond
	const maxBackoff = 10 * time.Second

	for {
		if ctx.Err() != nil {
			w.stopAllActiveTurns()
			return ctx.Err()
		}

		start := time.Now()
		err := w.runOnce(ctx)
		if ctx.Err() != nil {
			w.stopAllActiveTurns()
			return ctx.Err()
		}
		if time.Since(start) > 15*time.Second {
			backoff = 250 * time.Millisecond
		}
		w.logger.Warn("coordinator connection lost; reconnecting", "err", err, "backoff", backoff)

		select {
		case <-ctx.Done():
			w.stopAllActiveTurns()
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
	}

	// Send initial register frame synchronously before starting read loop so the
	// Coordinator atomically reconciles sessions + unacked frames first.
	regBytes, err := w.buildRegisterBytes()
	if err != nil {
		return err
	}
	writeCtx, cancelWrite := context.WithTimeout(connCtx, writeTimeout)
	err = ws.Write(writeCtx, websocket.MessageText, regBytes)
	cancelWrite()
	if err != nil {
		return fmt.Errorf("write register: %w", err)
	}

	w.mu.Lock()
	w.conn = cw
	w.mu.Unlock()
	defer func() {
		cw.closed.Store(true)
		w.mu.Lock()
		if w.conn == cw {
			w.conn = nil
		}
		w.mu.Unlock()
	}()

	// Single writer goroutine + periodic ping.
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

func (w *Worker) buildRegisterBytes() ([]byte, error) {
	harnessNames := make([]string, 0, len(w.harnesses))
	for name := range w.harnesses {
		harnessNames = append(harnessNames, name)
	}
	sort.Strings(harnessNames)

	w.mu.Lock()
	unackedEv := make([]protocol.TurnEventFrame, len(w.unackedEvents))
	copy(unackedEv, w.unackedEvents)
	unackedDone := make([]protocol.TurnDoneFrame, len(w.unackedDone))
	copy(unackedDone, w.unackedDone)
	w.mu.Unlock()

	reg := protocol.RegisterFrame{
		Type:              protocol.TypeRegister,
		WorkerID:          w.opts.WorkerID,
		Tags:              w.opts.Tags,
		MaxConcurrentRuns: w.opts.MaxConcurrentRuns,
		Harnesses:         harnessNames,
		ClonedRepos:       w.git.ClonedRepos(),
		Sessions:          w.sessions.All(),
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
		if err := json.Unmarshal(raw, &f); err == nil {
			w.handleAck(f)
		}
	case protocol.TypeStartTurn:
		var f protocol.StartTurnFrame
		if err := json.Unmarshal(raw, &f); err == nil {
			w.handleStartTurn(ctx, f)
		}
	case protocol.TypeSteerTurn:
		var f protocol.SteerTurnFrame
		if err := json.Unmarshal(raw, &f); err == nil {
			go w.handleSteerTurn(ctx, f)
		}
	case protocol.TypeStopTurn:
		var f protocol.StopTurnFrame
		if err := json.Unmarshal(raw, &f); err == nil {
			go w.handleStopTurn(ctx, f)
		}
	case protocol.TypeCleanupIssue:
		var f protocol.CleanupIssueFrame
		if err := json.Unmarshal(raw, &f); err == nil {
			go w.handleCleanupIssue(ctx, f)
		}
	default:
		w.logger.Warn("unknown frame type from coordinator", "type", env.Type)
	}
}

func (w *Worker) handleAck(f protocol.AckFrame) {
	w.mu.Lock()
	defer w.mu.Unlock()

	evOut := w.unackedEvents[:0]
	for _, ev := range w.unackedEvents {
		if ev.TurnID == f.TurnID && ev.Seq == f.Seq {
			continue
		}
		evOut = append(evOut, ev)
	}
	w.unackedEvents = evOut

	doneOut := w.unackedDone[:0]
	for _, d := range w.unackedDone {
		if d.TurnID == f.TurnID && d.Seq == f.Seq {
			continue
		}
		doneOut = append(doneOut, d)
	}
	w.unackedDone = doneOut
}

func (w *Worker) handleStartTurn(ctx context.Context, f protocol.StartTurnFrame) {
	w.mu.Lock()
	if _, dup := w.seenTurns[f.TurnID]; dup {
		w.mu.Unlock()
		w.logger.Info("ignoring duplicate start_turn", "turn_id", f.TurnID)
		return
	}
	w.recordSeenTurnLocked(f.TurnID)

	turnCtx, cancelSetup := context.WithCancel(ctx)
	at := &activeTurn{
		turnID:          f.TurnID,
		linearSessionID: f.LinearSessionID,
		issueKey:        f.IssueKey,
		cancelSetup:     cancelSetup,
	}
	w.activeTurns[f.TurnID] = at
	w.activeByIssue[f.IssueKey]++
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

	// Persist active turn marker before doing any work so restarts detect interrupted turns.
	sess, existed := w.sessions.Get(f.LinearSessionID)
	if !existed {
		sess = protocol.SessionInfo{
			LinearSessionID: f.LinearSessionID,
			IssueKey:        f.IssueKey,
			Repo:            f.RepoSpec.Name,
			Harness:         f.Harness,
			Delegated:       f.Delegated,
			CreatedAt:       time.Now().UTC(),
		}
	}
	sess.ActiveTurnID = f.TurnID
	if f.ResumeSessionID != "" && sess.HarnessSessionID == "" {
		sess.HarnessSessionID = f.ResumeSessionID
	}
	if err := w.sessions.Upsert(sess); err != nil {
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("persist session: %v", err))
		return
	}

	h, ok := w.harnesses[f.Harness]
	if !ok {
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("harness %q not available on worker %q", f.Harness, w.opts.WorkerID))
		return
	}

	setupOK := w.sessions.IsWorktreeSetupOK(f.RepoSpec.GitHub, f.IssueKey)
	wtDir, freshSetup, err := w.git.EnsureWorktree(turnCtx, f.RepoSpec, f.IssueKey, f.BranchName, f.BaseBranch, setupOK)
	if err != nil {
		if at.isStopped() || errors.Is(err, context.Canceled) {
			w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
			return
		}
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("worktree setup: %v", err))
		return
	}
	if freshSetup {
		_ = w.sessions.MarkWorktreeSetupOK(f.RepoSpec.GitHub, f.IssueKey, true)
	}

	// If stop_turn arrived during worktree setup, exit cleanly before launching Harness.
	if at.isStopped() || turnCtx.Err() != nil {
		w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
		return
	}

	rawLogPath := filepath.Join(w.opts.WorkRoot, "logs", f.IssueKey, f.TurnID+".jsonl")
	_ = os.MkdirAll(filepath.Dir(rawLogPath), 0o755)

	// Worker-side 1-behind assistant text buffer (ARCHITECTURE.md §5.3).
	var textMu sync.Mutex
	var pendingText string

	flushPendingText := func() {
		if pendingText == "" {
			return
		}
		body := pendingText
		pendingText = ""
		w.sendTurnEvent(protocol.TurnEventFrame{
			Type:            protocol.TypeTurnEvent,
			LinearSessionID: f.LinearSessionID,
			TurnID:          f.TurnID,
			Seq:             at.nextSeq(),
			Kind:            protocol.EventThought,
			Body:            body,
		})
	}

	emit := func(ev harness.NormalizedEvent) {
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
			w.sendTurnEvent(protocol.TurnEventFrame{
				Type:            protocol.TypeTurnEvent,
				LinearSessionID: f.LinearSessionID,
				TurnID:          f.TurnID,
				Seq:             at.nextSeq(),
				Kind:            protocol.EventThought,
				Body:            ev.Body,
			})
		case harness.EventActionStart:
			flushPendingText()
			w.sendTurnEvent(protocol.TurnEventFrame{
				Type:            protocol.TypeTurnEvent,
				LinearSessionID: f.LinearSessionID,
				TurnID:          f.TurnID,
				Seq:             at.nextSeq(),
				Kind:            protocol.EventActionStart,
				ToolName:        ev.ToolName,
				ToolCallID:      ev.ToolCallID,
				Parameter:       harness.Truncate(ev.Parameter, harness.DefaultOutputLimit),
			})
		case harness.EventActionEnd:
			flushPendingText()
			w.sendTurnEvent(protocol.TurnEventFrame{
				Type:            protocol.TypeTurnEvent,
				LinearSessionID: f.LinearSessionID,
				TurnID:          f.TurnID,
				Seq:             at.nextSeq(),
				Kind:            protocol.EventActionEnd,
				ToolName:        ev.ToolName,
				ToolCallID:      ev.ToolCallID,
				Parameter:       harness.Truncate(ev.Parameter, harness.DefaultOutputLimit),
				Body:            harness.Truncate(ev.Body, harness.DefaultOutputLimit),
			})
		case harness.EventError:
			flushPendingText()
			w.sendTurnEvent(protocol.TurnEventFrame{
				Type:            protocol.TypeTurnEvent,
				LinearSessionID: f.LinearSessionID,
				TurnID:          f.TurnID,
				Seq:             at.nextSeq(),
				Kind:            protocol.EventError,
				Body:            ev.Body,
			})
		}
	}

	resumeID := f.ResumeSessionID
	if resumeID == "" {
		resumeID = sess.HarnessSessionID
	}

	handle, err := h.Start(turnCtx, harness.RunRequest{
		WorkDir:         wtDir,
		Prompt:          f.Prompt,
		Model:           f.Model,
		ResumeSessionID: resumeID,
		Env:             f.Env,
		RawLogPath:      rawLogPath,
	}, emit)
	if err != nil {
		if at.isStopped() {
			w.finishTurn(at, sess, protocol.StatusInterrupted, "", "")
			return
		}
		w.finishTurn(at, sess, protocol.StatusFailed, "", fmt.Sprintf("start harness %s: %v", f.Harness, err))
		return
	}

	at.mu.Lock()
	at.handle = handle
	alreadyStopped := at.stopped
	at.mu.Unlock()
	if alreadyStopped {
		_ = handle.Stop(context.Background())
	}

	res, waitErr := handle.Wait()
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

	if at.isStopped() || res.Interrupted {
		w.finishTurn(at, sess, protocol.StatusInterrupted, finalText, "")
		return
	}
	if waitErr != nil {
		w.finishTurn(at, sess, protocol.StatusFailed, finalText, waitErr.Error())
		return
	}
	w.finishTurn(at, sess, protocol.StatusCompleted, finalText, "")
}

func (w *Worker) finishTurn(at *activeTurn, sess protocol.SessionInfo, status, finalText, errMsg string) {
	sess.ActiveTurnID = ""
	_ = w.sessions.Upsert(sess)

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
	w.sendTurnDone(done)
}

func (w *Worker) handleSteerTurn(ctx context.Context, f protocol.SteerTurnFrame) {
	w.mu.Lock()
	at := w.activeTurns[f.TurnID]
	w.mu.Unlock()

	accepted := false
	if at != nil {
		at.mu.Lock()
		h := at.handle
		stopped := at.stopped
		at.mu.Unlock()
		if h != nil && !stopped {
			if err := h.Steer(ctx, f.Message); err == nil {
				accepted = true
			}
		}
	}

	res := protocol.SteerResultFrame{
		Type:            protocol.TypeSteerResult,
		LinearSessionID: f.LinearSessionID,
		TurnID:          f.TurnID,
		SteerID:         f.SteerID,
		Accepted:        accepted,
	}
	if data, err := protocol.MarshalFrame(res); err == nil {
		w.mu.Lock()
		cw := w.conn
		w.mu.Unlock()
		cw.enqueue(data)
	}
}

func (w *Worker) handleStopTurn(ctx context.Context, f protocol.StopTurnFrame) {
	w.mu.Lock()
	at := w.activeTurns[f.TurnID]
	w.mu.Unlock()
	if at == nil {
		return
	}

	at.mu.Lock()
	at.stopped = true
	h := at.handle
	at.mu.Unlock()

	at.cancelSetup()
	if h != nil {
		_ = h.Stop(ctx)
	}
}

func (w *Worker) handleCleanupIssue(ctx context.Context, f protocol.CleanupIssueFrame) {
	w.mu.Lock()
	active := w.activeByIssue[f.IssueKey]
	w.mu.Unlock()
	if active > 0 {
		w.logger.Warn("refusing cleanup_issue while turn is active", "issue", f.IssueKey, "active_turns", active)
		return
	}
	if err := w.git.CleanupWorktree(ctx, f.RepoGitHub, f.IssueKey, f.TeardownCmd); err != nil {
		w.logger.Warn("cleanup worktree failed", "issue", f.IssueKey, "err", err)
	}
	if err := w.sessions.DeleteByIssue(f.RepoGitHub, f.IssueKey); err != nil {
		w.logger.Warn("delete session metadata failed", "issue", f.IssueKey, "err", err)
	}
}

func (w *Worker) sendTurnEvent(ev protocol.TurnEventFrame) {
	data, err := protocol.MarshalFrame(ev)
	if err != nil {
		return
	}
	w.mu.Lock()
	if len(w.unackedEvents) >= maxUnackedEvents {
		w.dropLowPriorityUnackedLocked()
	}
	w.unackedEvents = append(w.unackedEvents, ev)
	cw := w.conn
	w.mu.Unlock()
	cw.enqueue(data)
}

func (w *Worker) dropLowPriorityUnackedLocked() {
	// Drop the oldest thought or ephemeral action_start; never drop errors or turn_done.
	for i, ev := range w.unackedEvents {
		if ev.Kind == protocol.EventThought || ev.Kind == protocol.EventActionStart {
			w.unackedEvents = append(w.unackedEvents[:i], w.unackedEvents[i+1:]...)
			return
		}
	}
	if len(w.unackedEvents) > 0 {
		w.unackedEvents = w.unackedEvents[1:]
	}
}

func (w *Worker) sendTurnDone(done protocol.TurnDoneFrame) {
	data, err := protocol.MarshalFrame(done)
	if err != nil {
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

	for _, at := range turns {
		at.mu.Lock()
		at.stopped = true
		h := at.handle
		at.mu.Unlock()
		at.cancelSetup()
		if h != nil {
			_ = h.Stop(context.Background())
		}
	}
}

func (t *activeTurn) isStopped() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.stopped
}
