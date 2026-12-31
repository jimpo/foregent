package linear

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

// DelegationCommentMarker is Linear's synthetic comment body on delegated sessions.
const DelegationCommentMarker = "This thread is for an agent session"

const (
	// Accept retries up to 7 hours old (Linear retries at 1m, 1h, 6h with the original
	// webhookTimestamp) and up to 5 minutes of clock skew in the future.
	maxWebhookAge    = 7 * time.Hour
	maxWebhookFuture = 5 * time.Minute
)

// VerifySignature checks Linear-Signature (hex-encoded HMAC-SHA256 over raw body).
func VerifySignature(secret string, body []byte, signature string) bool {
	if secret == "" || signature == "" {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	expected := hex.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(expected), []byte(strings.ToLower(strings.TrimSpace(signature))))
}

// ValidateTimestamp checks that webhookTimestamp (Unix milliseconds) is within the
// accepted replay/retry window. Zero timestamps (omitted by older payloads) are rejected.
func ValidateTimestamp(tsMillis int64, now time.Time) bool {
	if tsMillis <= 0 {
		return false
	}
	ts := time.UnixMilli(tsMillis)
	age := now.Sub(ts)
	return age <= maxWebhookAge && age >= -maxWebhookFuture
}

// Deduper is a bounded ring buffer dropping duplicate webhook delivery keys.
type Deduper struct {
	mu   sync.Mutex
	ring []string
	seen map[string]struct{}
	idx  int
}

// NewDeduper creates a Deduper remembering the last capacity keys.
func NewDeduper(capacity int) *Deduper {
	if capacity <= 0 {
		capacity = 256
	}
	return &Deduper{
		ring: make([]string, capacity),
		seen: make(map[string]struct{}, capacity),
	}
}

// SeenBefore records key and returns true if it was already in the ring buffer.
func (d *Deduper) SeenBefore(key string) bool {
	if key == "" {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.seen[key]; ok {
		return true
	}
	if old := d.ring[d.idx]; old != "" {
		delete(d.seen, old)
	}
	d.ring[d.idx] = key
	d.seen[key] = struct{}{}
	d.idx = (d.idx + 1) % len(d.ring)
	return false
}

// GuidanceItem is workspace/team guidance attached to AgentSessionEvent payloads.
type GuidanceItem struct {
	ID   string `json:"id"`
	Body string `json:"body"`
}

// WebhookIssue is the inline issue object present in AgentSessionEvent / Issue webhooks.
type WebhookIssue struct {
	ID          string `json:"id"`
	Identifier  string `json:"identifier"`
	Title       string `json:"title"`
	Description string `json:"description"`
	URL         string `json:"url"`
	BranchName  string `json:"branchName"`
	ParentID    string `json:"parentId"`
	AssigneeID  string `json:"assigneeId"`
	Assignee    *User  `json:"assignee"`
	StateID     string `json:"stateId"`
	State       *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"state"`
	Team *struct {
		ID  string `json:"id"`
		Key string `json:"key"`
	} `json:"team"`
}

// WebhookComment is the triggering comment on AgentSessionEvent.
type WebhookComment struct {
	ID   string `json:"id"`
	Body string `json:"body"`
	User *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"user"`
}

// WebhookAgentSession is the agentSession field on AgentSessionEvent payloads.
type WebhookAgentSession struct {
	ID      string          `json:"id"`
	IssueID string          `json:"issueId"`
	Issue   *WebhookIssue   `json:"issue"`
	Comment *WebhookComment `json:"comment"`
	Creator *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"creator"`
}

// WebhookAgentActivity is the agentActivity field on AgentSessionEvent prompted payloads.
type WebhookAgentActivity struct {
	ID      string `json:"id"`
	Signal  string `json:"signal"`
	Content struct {
		Type string `json:"type"`
		Body string `json:"body"`
	} `json:"content"`
	User *struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"user"`
}

// WebhookActor is the actor field on Linear webhooks.
type WebhookActor struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Type string `json:"type"`
}

// WebhookPayload covers the Linear webhook types Foregent handles.
type WebhookPayload struct {
	Type             string                `json:"type"`
	Action           string                `json:"action"`
	OrganizationID   string                `json:"organizationId"`
	WebhookTimestamp int64                 `json:"webhookTimestamp"`
	Actor            *WebhookActor         `json:"actor"`
	AgentSession     *WebhookAgentSession  `json:"agentSession"`
	AgentActivity    *WebhookAgentActivity `json:"agentActivity"`
	Guidance         []GuidanceItem        `json:"guidance"`
	Data             json.RawMessage       `json:"data"`
	UpdatedFrom      map[string]any        `json:"updatedFrom"`
	Notification     *struct {
		Type    string        `json:"type"`
		IssueID string        `json:"issueId"`
		Issue   *WebhookIssue `json:"issue"`
	} `json:"notification"`
}

// ParseWebhook decodes raw Linear webhook JSON.
func ParseWebhook(body []byte) (*WebhookPayload, error) {
	var p WebhookPayload
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, fmt.Errorf("parse linear webhook: %w", err)
	}
	return &p, nil
}

// IsMentionTriggered distinguishes an @mention comment from a delegation session.
func (s *WebhookAgentSession) IsMentionTriggered() bool {
	if s == nil || s.Comment == nil {
		return false
	}
	body := strings.TrimSpace(s.Comment.Body)
	if body == "" {
		return false
	}
	return !strings.Contains(body, DelegationCommentMarker)
}

// IsStopSignal reports whether a prompted AgentSessionEvent requests stopping the Turn.
func (a *WebhookAgentActivity) IsStopSignal() bool {
	if a == nil {
		return false
	}
	if strings.EqualFold(a.Signal, "stop") {
		return true
	}
	return strings.EqualFold(strings.TrimSpace(a.Content.Body), "stop")
}

// IssueData decodes payload.Data as a WebhookIssue (for Issue update/remove events).
func (p *WebhookPayload) IssueData() (*WebhookIssue, error) {
	if len(p.Data) == 0 {
		return nil, fmt.Errorf("webhook missing data")
	}
	var issue WebhookIssue
	if err := json.Unmarshal(p.Data, &issue); err != nil {
		return nil, fmt.Errorf("decode issue data: %w", err)
	}
	return &issue, nil
}

// ActorID returns the actor's user/app ID if present.
func (p *WebhookPayload) ActorID() string {
	if p.Actor != nil {
		return p.Actor.ID
	}
	return ""
}
