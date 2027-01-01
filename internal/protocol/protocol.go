package protocol

import (
	"encoding/json"
	"time"
)

// MaxWSMessageBytes is the explicit WebSocket frame read limit (4 MiB) for both
// Coordinator and Worker, well above large hydrated prompts and register payloads.
const MaxWSMessageBytes = 4 << 20

// Frame type discriminators.
const (
	TypeRegister     = "register"
	TypeTurnEvent    = "turn_event"
	TypeTurnDone     = "turn_done"
	TypeSteerResult  = "steer_result"
	TypeAck          = "ack"
	TypeStartTurn    = "start_turn"
	TypeSteerTurn    = "steer_turn"
	TypeStopTurn     = "stop_turn"
	TypeCleanupIssue = "cleanup_issue"
)

// Normalized Turn event kinds sent from Worker to Coordinator.
const (
	EventThought     = "thought"
	EventActionStart = "action_start"
	EventActionEnd   = "action_end"
	EventError       = "error"
)

// TurnDone status values.
const (
	StatusCompleted   = "completed"
	StatusInterrupted = "interrupted"
	StatusFailed      = "failed"
)

// Envelope extracts only the frame type discriminator before decoding the full frame.
type Envelope struct {
	Type string `json:"type"`
}

// DotfilesSpec carries the optional Dotfiles Overlay reference inside RepoSpec.
type DotfilesSpec struct {
	Repo string `json:"repo"`
	Path string `json:"path,omitempty"`
}

// RepoSpec is the per-Repo subset sent to Workers on start_turn.
type RepoSpec struct {
	Name          string        `json:"name"`
	GitHub        string        `json:"github"`
	DefaultBranch string        `json:"default_branch"`
	MergePolicy   string        `json:"merge_policy"`
	Dotfiles      *DotfilesSpec `json:"dotfiles,omitempty"`
	SetupCmd      string        `json:"setup_cmd,omitempty"`
	TeardownCmd   string        `json:"teardown_cmd,omitempty"`
}

// SessionInfo describes one local Session persisted on a Worker.
type SessionInfo struct {
	LinearSessionID  string    `json:"linear_session_id"`
	IssueKey         string    `json:"issue_key"`
	Repo             string    `json:"repo"`
	Harness          string    `json:"harness"`
	Model            string    `json:"model,omitempty"`
	BranchName       string    `json:"branch_name,omitempty"`
	BaseBranch       string    `json:"base_branch,omitempty"`
	HarnessSessionID string    `json:"harness_session_id,omitempty"`
	Delegated        bool      `json:"delegated"`
	CreatedAt        time.Time `json:"created_at"`
	ActiveTurnID     string    `json:"active_turn_id,omitempty"`
}

// RegisterFrame is sent by a Worker immediately after WebSocket connect/reconnect.
// UnackedEvents and UnackedDone are reconciled atomically with Sessions by the Coordinator.
type RegisterFrame struct {
	Type              string           `json:"type"`
	WorkerID          string           `json:"worker_id"`
	Tags              []string         `json:"tags,omitempty"`
	MaxConcurrentRuns int              `json:"max_concurrent_runs"`
	Harnesses         []string         `json:"harnesses,omitempty"`
	ClonedRepos       []string         `json:"cloned_repos,omitempty"`
	Sessions          []SessionInfo    `json:"sessions,omitempty"`
	UnackedEvents     []TurnEventFrame `json:"unacked_events,omitempty"`
	UnackedDone       []TurnDoneFrame  `json:"unacked_done,omitempty"`
}

// TurnEventFrame streams one normalized Harness event to the Coordinator.
type TurnEventFrame struct {
	Type            string `json:"type"`
	LinearSessionID string `json:"linear_session_id"`
	TurnID          string `json:"turn_id"`
	Seq             int64  `json:"seq"`
	Kind            string `json:"kind"`
	Ephemeral       bool   `json:"ephemeral,omitempty"`
	ToolName        string `json:"tool_name,omitempty"`
	ToolCallID      string `json:"tool_call_id,omitempty"`
	Parameter       string `json:"parameter,omitempty"`
	Body            string `json:"body,omitempty"`
}

// TurnDoneFrame signals completion, interruption, or failure of a Turn.
// Seq shares the Turn's monotonic sequence space so ack covers TurnDone too.
type TurnDoneFrame struct {
	Type             string `json:"type"`
	LinearSessionID  string `json:"linear_session_id"`
	TurnID           string `json:"turn_id"`
	Seq              int64  `json:"seq"`
	HarnessSessionID string `json:"harness_session_id,omitempty"`
	Status           string `json:"status"`
	FinalText        string `json:"final_text,omitempty"`
	Error            string `json:"error,omitempty"`
}

// SteerResultFrame reports whether a steer_turn was accepted by the running Harness.
type SteerResultFrame struct {
	Type            string `json:"type"`
	LinearSessionID string `json:"linear_session_id"`
	TurnID          string `json:"turn_id"`
	SteerID         string `json:"steer_id"`
	Accepted        bool   `json:"accepted"`
}

// AckFrame confirms the Coordinator handled (or permanently failed) a TurnEvent or TurnDone.
type AckFrame struct {
	Type   string `json:"type"`
	TurnID string `json:"turn_id"`
	Seq    int64  `json:"seq"`
}

// StartTurnFrame dispatches a new or resumed Turn to a Worker.
type StartTurnFrame struct {
	Type            string            `json:"type"`
	LinearSessionID string            `json:"linear_session_id"`
	TurnID          string            `json:"turn_id"`
	IssueKey        string            `json:"issue_key"`
	IsInitial       bool              `json:"is_initial"`
	Delegated       bool              `json:"delegated"`
	Prompt          string            `json:"prompt"`
	RepoSpec        RepoSpec          `json:"repo_spec"`
	BranchName      string            `json:"branch_name"`
	BaseBranch      string            `json:"base_branch"`
	Harness         string            `json:"harness"`
	Model           string            `json:"model,omitempty"`
	ResumeSessionID string            `json:"resume_session_id,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
	DotfilesToken   string            `json:"dotfiles_token,omitempty"`
}

// SteerTurnFrame injects a follow-up message into an active Turn.
type SteerTurnFrame struct {
	Type            string `json:"type"`
	LinearSessionID string `json:"linear_session_id"`
	TurnID          string `json:"turn_id"`
	SteerID         string `json:"steer_id"`
	Message         string `json:"message"`
}

// StopTurnFrame interrupts an active Turn (or cancels worktree setup in progress).
type StopTurnFrame struct {
	Type            string `json:"type"`
	LinearSessionID string `json:"linear_session_id"`
	TurnID          string `json:"turn_id"`
}

// CleanupIssueFrame requests Worktree teardown for a closed or unassigned Issue.
type CleanupIssueFrame struct {
	Type        string `json:"type"`
	IssueKey    string `json:"issue_key"`
	RepoGitHub  string `json:"repo_github"`
	TeardownCmd string `json:"teardown_cmd,omitempty"`
}

// MarshalFrame encodes any frame to JSON bytes.
func MarshalFrame(v any) ([]byte, error) {
	return json.Marshal(v)
}
