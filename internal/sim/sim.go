package sim

import (
	"bytes"
	"context"
	"crypto"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jimpo/foregent/internal/linear"
)

var (
	simRSAOnce sync.Once
	simRSAKey  *rsa.PrivateKey
	simRSAPEM  string
)

func getSimRSAKey() (*rsa.PrivateKey, string) {
	simRSAOnce.Do(func() {
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			panic(fmt.Sprintf("sim generate rsa key: %v", err))
		}
		simRSAKey = key
		simRSAPEM = string(pem.EncodeToMemory(&pem.Block{
			Type:  "RSA PRIVATE KEY",
			Bytes: x509.MarshalPKCS1PrivateKey(key),
		}))
	})
	return simRSAKey, simRSAPEM
}

// RecordedActivity is one createAgentActivity mutation received by the simulator.
type RecordedActivity struct {
	ID             string         `json:"id"`
	AgentSessionID string         `json:"agentSessionId"`
	Content        map[string]any `json:"content"`
	Ephemeral      *bool          `json:"ephemeral,omitempty"`
	Signal         string         `json:"signal,omitempty"`
	SignalMetadata map[string]any `json:"signalMetadata,omitempty"`
	Timestamp      time.Time      `json:"timestamp"`
}

// RecordedPlanUpdate is one agentSessionUpdate plan mutation received by the simulator.
type RecordedPlanUpdate struct {
	AgentSessionID string             `json:"agentSessionId"`
	Entries        []linear.PlanEntry `json:"entries"`
	Timestamp      time.Time          `json:"timestamp"`
}

// CreateIssueOpts configures a simulated Linear Issue.
type CreateIssueOpts struct {
	Identifier  string
	Title       string
	Description string
	TeamKey     string
	ProjectName string
	Labels      []string
	BranchName  string
	StateType   string // default "backlog"
	ParentKey   string
	Assignee    *linear.User
	Attachments []linear.Attachment
}

// Sim is a wire-level fake Linear (and GitHub) HTTP server that speaks real
// OAuth, GraphQL, and HMAC-signed webhook protocols against an unmodified Coordinator.
type Sim struct {
	LinearWebhookSecret    string
	GitHubWebhookSecret    string
	AppUserID              string
	CoordinatorURL         string
	GitHubAppID            string
	GitHubAppSlug          string
	GitHubBotUserID        int64
	GitHubAppPrivateKeyPEM string

	server *httptest.Server

	seq          atomic.Int64
	tokenCount   atomic.Int64
	ghTokenCount atomic.Int64
	ghPubKey     *rsa.PublicKey

	mu           sync.Mutex
	validToken   string
	force401     bool
	issues       map[string]*simIssue // keyed by identifier (e.g. JIM-1)
	issuesByID   map[string]*simIssue // keyed by UUID
	sessions     map[string]*simSession
	activities   map[string][]RecordedActivity
	planUpdates  map[string][]RecordedPlanUpdate
	statusChecks map[string]int
	notifyCh     chan struct{}

	// GitHub simulation state (used in M3).
	ghForce401      bool
	ghInstallations map[string]int64
	ghPulls         map[string]map[int]SimPR // repo -> number -> PR
	ghMergeSequence map[string][]string      // issueKey -> sequence of mergeable states (for UNKNOWN retry tests)
}

// SimPR models a simulated GitHub pull request.
type SimPR struct {
	Number           int
	HeadRef          string
	HeadRepo         string
	HeadSHA          string
	BaseRef          string
	Mergeable        string // MERGEABLE, CONFLICTING, UNKNOWN
	MergeStateStatus string // CLEAN, DIRTY, BEHIND, UNKNOWN
}

type simIssue struct {
	issue linear.Issue
}

type simSession struct {
	id        string
	issueKey  string
	delegated bool
}

var defaultTeamStates = []linear.WorkflowState{
	{ID: "state-backlog", Name: "Backlog", Type: "backlog", Position: 0},
	{ID: "state-in-progress", Name: "In Progress", Type: "started", Position: 1},
	{ID: "state-in-review", Name: "In Review", Type: "started", Position: 2},
	{ID: "state-done", Name: "Done", Type: "completed", Position: 3},
	{ID: "state-canceled", Name: "Canceled", Type: "canceled", Position: 4},
}

// New starts a wire-level Linear + GitHub simulator on 127.0.0.1:0.
func New(linearSecret, githubSecret string) *Sim {
	privKey, privPEM := getSimRSAKey()
	s := &Sim{
		LinearWebhookSecret:    linearSecret,
		GitHubWebhookSecret:    githubSecret,
		AppUserID:              "app-user-foregent",
		GitHubAppID:            "1",
		GitHubAppSlug:          "foregent",
		GitHubBotUserID:        123456,
		GitHubAppPrivateKeyPEM: privPEM,
		ghPubKey:               &privKey.PublicKey,
		issues:                 make(map[string]*simIssue),
		issuesByID:             make(map[string]*simIssue),
		sessions:               make(map[string]*simSession),
		activities:             make(map[string][]RecordedActivity),
		planUpdates:            make(map[string][]RecordedPlanUpdate),
		statusChecks:           make(map[string]int),
		notifyCh:               make(chan struct{}),
		ghInstallations: map[string]int64{
			"jimpo": 101,
			"sim":   102,
			"acme":  103,
		},
		ghPulls:         make(map[string]map[int]SimPR),
		ghMergeSequence: make(map[string][]string),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	return s
}

// Close shuts down the simulator HTTP server.
func (s *Sim) Close() {
	if s.server != nil {
		s.server.Close()
	}
}

// URL returns the base HTTP URL for both Linear (LINEAR_API_URL) and GitHub (GITHUB_API_URL).
func (s *Sim) URL() string { return s.server.URL }

// SetForce401Once causes the next GraphQL call to return 401 so token refresh can be tested.
func (s *Sim) SetForce401Once() {
	s.mu.Lock()
	s.force401 = true
	s.mu.Unlock()
}

// SetForceGitHub401Once causes the next GitHub REST or GraphQL call to return 401
// so GitHub App installation token refresh can be tested.
func (s *Sim) SetForceGitHub401Once() {
	s.mu.Lock()
	s.ghForce401 = true
	s.mu.Unlock()
}

// CreateIssue adds a Linear Issue to the simulator store.
func (s *Sim) CreateIssue(opts CreateIssueOpts) linear.Issue {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := s.seq.Add(1)
	teamKey := opts.TeamKey
	if teamKey == "" {
		teamKey = "JIM"
	}
	ident := opts.Identifier
	if ident == "" {
		ident = fmt.Sprintf("%s-%d", teamKey, n)
	}
	state := defaultTeamStates[0]
	if opts.StateType != "" {
		for _, st := range defaultTeamStates {
			if st.Type == opts.StateType || strings.EqualFold(st.Name, opts.StateType) {
				state = st
				break
			}
		}
	}
	branch := opts.BranchName
	if branch == "" {
		branch = "agent/" + strings.ToLower(ident)
	}

	iss := linear.Issue{
		ID:          fmt.Sprintf("issue-uuid-%d", n),
		Identifier:  ident,
		Title:       opts.Title,
		Description: opts.Description,
		URL:         fmt.Sprintf("https://linear.app/sim/issue/%s", ident),
		BranchName:  branch,
		State:       state,
		TeamID:      "team-" + strings.ToLower(teamKey),
		TeamKey:     teamKey,
		TeamStates:  append([]linear.WorkflowState(nil), defaultTeamStates...),
		ProjectName: opts.ProjectName,
		Labels:      append([]string(nil), opts.Labels...),
		Attachments: append([]linear.Attachment(nil), opts.Attachments...),
	}
	if opts.Assignee != nil {
		iss.Assignee = &linear.User{
			ID:   opts.Assignee.ID,
			Name: opts.Assignee.Name,
		}
	}
	if opts.ParentKey != "" {
		if parent, ok := s.issues[opts.ParentKey]; ok {
			iss.Parent = &linear.IssueSummary{
				ID:         parent.issue.ID,
				Identifier: parent.issue.Identifier,
				Title:      parent.issue.Title,
				BranchName: parent.issue.BranchName,
				StateName:  parent.issue.State.Name,
				StateType:  parent.issue.State.Type,
			}
			parent.issue.Children = append(parent.issue.Children, linear.IssueSummary{
				ID:         iss.ID,
				Identifier: iss.Identifier,
				Title:      iss.Title,
				BranchName: iss.BranchName,
				StateName:  iss.State.Name,
				StateType:  iss.State.Type,
			})
		}
	}
	si := &simIssue{issue: iss}
	s.issues[ident] = si
	s.issuesByID[iss.ID] = si
	return iss
}

// GetIssue returns a copy of the current Issue state in the simulator.
func (s *Sim) GetIssue(key string) (linear.Issue, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	si, ok := s.issues[key]
	if !ok {
		return linear.Issue{}, false
	}
	return si.issue, true
}

// AddPR registers a simulated GitHub PR for M3 webhook/mergeability tests.
func (s *Sim) AddPR(repo string, pr SimPR) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if owner, _, ok := strings.Cut(repo, "/"); ok && owner != "" {
		ownerKey := strings.ToLower(owner)
		if _, exists := s.ghInstallations[ownerKey]; !exists {
			nextID := int64(104)
			for _, id := range s.ghInstallations {
				if id >= nextID {
					nextID = id + 1
				}
			}
			s.ghInstallations[ownerKey] = nextID
		}
	}
	if s.ghPulls[repo] == nil {
		s.ghPulls[repo] = make(map[int]SimPR)
	}
	if pr.HeadRepo == "" {
		pr.HeadRepo = repo
	}
	if pr.BaseRef == "" {
		pr.BaseRef = "main"
	}
	s.ghPulls[repo][pr.Number] = pr
}

// SetMergeabilitySequence configures successive GraphQL mergeable answers for an Issue key
// (e.g. ["UNKNOWN", "UNKNOWN", "CONFLICTING"]) to test retry logic.
func (s *Sim) SetMergeabilitySequence(issueKey string, seq []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ghMergeSequence[issueKey] = append([]string(nil), seq...)
}

// DelegateIssue creates a delegated AgentSession and sends an HMAC-signed webhook.
func (s *Sim) DelegateIssue(issueKey string) (string, error) {
	return s.createSession(issueKey, linear.DelegationCommentMarker, true)
}

// MentionIssue creates an @mention AgentSession and sends an HMAC-signed webhook.
func (s *Sim) MentionIssue(issueKey, commentBody string) (string, error) {
	return s.createSession(issueKey, commentBody, false)
}

func (s *Sim) createSession(issueKey, commentBody string, delegated bool) (string, error) {
	s.mu.Lock()
	si, ok := s.issues[issueKey]
	if !ok {
		s.mu.Unlock()
		return "", fmt.Errorf("sim issue %q not found", issueKey)
	}
	sessID := fmt.Sprintf("session-%d", s.seq.Add(1))
	s.sessions[sessID] = &simSession{id: sessID, issueKey: issueKey, delegated: delegated}
	iss := si.issue
	s.mu.Unlock()

	payload := map[string]any{
		"type":             "AgentSessionEvent",
		"action":           "created",
		"organizationId":   "org-sim",
		"webhookTimestamp": time.Now().UnixMilli(),
		"actor":            map[string]any{"id": "human-1", "name": "Jim", "type": "user"},
		"agentSession": map[string]any{
			"id":      sessID,
			"issueId": iss.ID,
			"issue": map[string]any{
				"id":          iss.ID,
				"identifier":  iss.Identifier,
				"title":       iss.Title,
				"description": iss.Description,
				"url":         iss.URL,
				"branchName":  iss.BranchName,
				"state":       map[string]any{"id": iss.State.ID, "name": iss.State.Name, "type": iss.State.Type},
				"team":        map[string]any{"id": iss.TeamID, "key": iss.TeamKey},
			},
			"comment": map[string]any{
				"id":   fmt.Sprintf("comment-%d", s.seq.Add(1)),
				"body": commentBody,
				"user": map[string]any{"id": "human-1", "name": "Jim"},
			},
		},
	}
	return sessID, s.SendLinearWebhook(payload)
}

// PromptSession delivers a human reply (AgentSessionEvent prompted) to the Coordinator.
func (s *Sim) PromptSession(sessionID, body string) error {
	return s.promptSession(sessionID, body, "")
}

// StopSession delivers a stop signal (AgentSessionEvent prompted, signal="stop").
func (s *Sim) StopSession(sessionID string) error {
	return s.promptSession(sessionID, "stop", "stop")
}

func (s *Sim) promptSession(sessionID, body, signal string) error {
	s.mu.Lock()
	sess, ok := s.sessions[sessionID]
	var iss linear.Issue
	if ok {
		if si, ok2 := s.issues[sess.issueKey]; ok2 {
			iss = si.issue
		}
	}
	s.mu.Unlock()

	agentSession := map[string]any{"id": sessionID}
	if iss.ID != "" {
		agentSession["issueId"] = iss.ID
		agentSession["issue"] = map[string]any{
			"id":          iss.ID,
			"identifier":  iss.Identifier,
			"title":       iss.Title,
			"description": iss.Description,
			"url":         iss.URL,
			"branchName":  iss.BranchName,
		}
	}
	actID := fmt.Sprintf("act-%d", s.seq.Add(1))
	actContent := map[string]any{"type": "prompt", "body": body}
	act := map[string]any{
		"id":      actID,
		"content": actContent,
		"user":    map[string]any{"id": "human-1", "name": "Jim"},
	}
	if signal != "" {
		act["signal"] = signal
	}
	// Match Linear: a user prompt activity is recorded on the session before the
	// webhook fires, transitioning status out of awaitingInput back to active.
	s.mu.Lock()
	s.activities[sessionID] = append(s.activities[sessionID], RecordedActivity{
		ID:             actID,
		AgentSessionID: sessionID,
		Content:        actContent,
		Signal:         signal,
		Timestamp:      time.Now().UTC(),
	})
	s.notifyLocked()
	s.mu.Unlock()
	return s.SendLinearWebhook(map[string]any{
		"type":             "AgentSessionEvent",
		"action":           "prompted",
		"organizationId":   "org-sim",
		"webhookTimestamp": time.Now().UnixMilli(),
		"actor":            map[string]any{"id": "human-1", "name": "Jim", "type": "user"},
		"agentSession":     agentSession,
		"agentActivity":    act,
	})
}

// UpdateIssueState changes an Issue's workflow state and fires a Linear Issue.update webhook.
// Set actorID to s.AppUserID to simulate an agent marking its own Issue Done.
func (s *Sim) UpdateIssueState(issueKey, stateTypeOrName, actorID string) error {
	return s.updateIssueState(issueKey, stateTypeOrName, actorID, true)
}

// UpdateIssueStateWithoutStatePayload behaves like UpdateIssueState but omits
// data.state from the webhook payload (forcing Coordinator GraphQL hydration).
func (s *Sim) UpdateIssueStateWithoutStatePayload(issueKey, stateTypeOrName, actorID string) error {
	return s.updateIssueState(issueKey, stateTypeOrName, actorID, false)
}

func (s *Sim) updateIssueState(issueKey, stateTypeOrName, actorID string, includeState bool) error {
	s.mu.Lock()
	si, ok := s.issues[issueKey]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("sim issue %q not found", issueKey)
	}
	prevStateID := si.issue.State.ID
	var target linear.WorkflowState
	for _, st := range defaultTeamStates {
		if st.Type == stateTypeOrName || strings.EqualFold(st.Name, stateTypeOrName) {
			target = st
			break
		}
	}
	if target.ID == "" {
		s.mu.Unlock()
		return fmt.Errorf("unknown state %q", stateTypeOrName)
	}
	si.issue.State = target
	iss := si.issue
	s.mu.Unlock()

	if actorID == "" {
		actorID = "human-1"
	}
	data := map[string]any{
		"id":          iss.ID,
		"identifier":  iss.Identifier,
		"title":       iss.Title,
		"description": iss.Description,
		"url":         iss.URL,
		"branchName":  iss.BranchName,
		"stateId":     target.ID,
	}
	if includeState {
		data["state"] = map[string]any{"id": target.ID, "name": target.Name, "type": target.Type}
	}
	if iss.Parent != nil {
		data["parentId"] = iss.Parent.ID
	}
	return s.SendLinearWebhook(map[string]any{
		"type":             "Issue",
		"action":           "update",
		"organizationId":   "org-sim",
		"webhookTimestamp": time.Now().UnixMilli(),
		"actor":            map[string]any{"id": actorID, "name": actorID},
		"data":             data,
		"updatedFrom":      map[string]any{"stateId": prevStateID},
	})
}

// UpdateIssueContent changes title/description and sends an Issue.update webhook.
func (s *Sim) UpdateIssueContent(issueKey, newTitle, newDesc, actorID string) error {
	s.mu.Lock()
	si, ok := s.issues[issueKey]
	if !ok {
		s.mu.Unlock()
		return fmt.Errorf("sim issue %q not found", issueKey)
	}
	updatedFrom := map[string]any{}
	if newTitle != "" && newTitle != si.issue.Title {
		updatedFrom["title"] = si.issue.Title
		si.issue.Title = newTitle
	}
	if newDesc != "" && newDesc != si.issue.Description {
		updatedFrom["description"] = si.issue.Description
		si.issue.Description = newDesc
	}
	iss := si.issue
	s.mu.Unlock()

	if actorID == "" {
		actorID = "human-1"
	}
	return s.SendLinearWebhook(map[string]any{
		"type":             "Issue",
		"action":           "update",
		"organizationId":   "org-sim",
		"webhookTimestamp": time.Now().UnixMilli(),
		"actor":            map[string]any{"id": actorID, "name": "Jim"},
		"data": map[string]any{
			"id":          iss.ID,
			"identifier":  iss.Identifier,
			"title":       iss.Title,
			"description": iss.Description,
			"url":         iss.URL,
		},
		"updatedFrom": updatedFrom,
	})
}

// SendLinearWebhook signs and POSTs an arbitrary Linear webhook payload to CoordinatorURL.
func (s *Sim) SendLinearWebhook(payload any) error {
	if s.CoordinatorURL == "" {
		return fmt.Errorf("CoordinatorURL not set on Sim")
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, []byte(s.LinearWebhookSecret))
	mac.Write(raw)
	sig := hex.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(s.CoordinatorURL, "/")+"/webhooks/linear", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Linear-Signature", sig)
	req.Header.Set("Linear-Delivery", fmt.Sprintf("deliv-%d", s.seq.Add(1)))

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("coordinator linear webhook HTTP %d", resp.StatusCode)
	}
	return nil
}

// SendGitHubWebhook signs and POSTs a GitHub webhook event to CoordinatorURL.
func (s *Sim) SendGitHubWebhook(event string, payload any) error {
	if s.CoordinatorURL == "" {
		return fmt.Errorf("CoordinatorURL not set on Sim")
	}
	deliveryID := fmt.Sprintf("gh-deliv-%d", s.seq.Add(1))
	// When payload is a map, attach a unique delivery marker so repeated synthetic
	// commands in foregent-sim don't collide on signature dedupe.
	if m, ok := payload.(map[string]any); ok {
		cloned := make(map[string]any, len(m)+1)
		for k, v := range m {
			cloned[k] = v
		}
		cloned["_sim_delivery_id"] = deliveryID
		payload = cloned
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, []byte(s.GitHubWebhookSecret))
	mac.Write(raw)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(s.CoordinatorURL, "/")+"/webhooks/github", bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", event)
	req.Header.Set("X-GitHub-Delivery", deliveryID)
	req.Header.Set("X-Hub-Signature-256", sig)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("coordinator github webhook HTTP %d", resp.StatusCode)
	}
	return nil
}

// Activities returns a copy of all recorded Linear AgentActivities for sessionID.
func (s *Sim) Activities(sessionID string) []RecordedActivity {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.activities[sessionID]
	out := make([]RecordedActivity, len(list))
	copy(out, list)
	return out
}

// PlanUpdates returns a deep copy of all recorded Linear AgentSession plan updates for sessionID.
func (s *Sim) PlanUpdates(sessionID string) []RecordedPlanUpdate {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.planUpdates[sessionID]
	out := make([]RecordedPlanUpdate, len(list))
	for i, u := range list {
		entries := make([]linear.PlanEntry, len(u.Entries))
		copy(entries, u.Entries)
		u.Entries = entries
		out[i] = u
	}
	return out
}

// WaitForActivity blocks until predicate returns true for sessionID's activities or ctx ends.
func (s *Sim) WaitForActivity(ctx context.Context, sessionID string, pred func([]RecordedActivity) bool) ([]RecordedActivity, error) {
	for {
		s.mu.Lock()
		list := append([]RecordedActivity(nil), s.activities[sessionID]...)
		ch := s.notifyCh
		s.mu.Unlock()
		if pred(list) {
			return list, nil
		}
		select {
		case <-ctx.Done():
			return list, ctx.Err()
		case <-ch:
		}
	}
}

// WaitForStatusCheck blocks until at least minCount AgentSessionStatus queries
// have been served for sessionID (or ctx is canceled).
func (s *Sim) WaitForStatusCheck(ctx context.Context, sessionID string, minCount int) (int, error) {
	for {
		s.mu.Lock()
		count := s.statusChecks[sessionID]
		ch := s.notifyCh
		s.mu.Unlock()
		if count >= minCount {
			return count, nil
		}
		select {
		case <-ctx.Done():
			return count, ctx.Err()
		case <-ch:
		}
	}
}

func (s *Sim) notifyLocked() {
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
}

func (s *Sim) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/oauth/token":
		n := s.tokenCount.Add(1)
		tok := fmt.Sprintf("sim-token-%d", n)
		s.mu.Lock()
		s.validToken = tok
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": tok,
			"expires_in":   3600 * 24 * 30,
		})
	case r.Method == http.MethodGet && r.URL.Path == "/app":
		if !s.verifyGitHubJWT(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":   1,
			"slug": s.GitHubAppSlug,
		})
	case r.Method == http.MethodGet && r.URL.Path == "/app/installations":
		if !s.verifyGitHubJWT(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		page := r.URL.Query().Get("page")
		if page != "" && page != "1" {
			_, _ = w.Write([]byte("[]"))
			return
		}
		type instItem struct {
			ID      int64 `json:"id"`
			Account struct {
				Login string `json:"login"`
			} `json:"account"`
		}
		s.mu.Lock()
		items := make([]instItem, 0, len(s.ghInstallations))
		for owner, id := range s.ghInstallations {
			var it instItem
			it.ID = id
			it.Account.Login = owner
			items = append(items, it)
		}
		s.mu.Unlock()
		sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
		_ = json.NewEncoder(w).Encode(items)
	case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/app/installations/") && strings.HasSuffix(r.URL.Path, "/access_tokens"):
		if !s.verifyGitHubJWT(r) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		idStr := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/app/installations/"), "/access_tokens")
		instID, err := strconv.ParseInt(idStr, 10, 64)
		if err != nil || instID <= 0 {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"token":      fmt.Sprintf("ghs_sim_%d_%d", instID, s.ghTokenCount.Add(1)),
			"expires_at": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
		})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/users/"):
		login := strings.TrimPrefix(r.URL.Path, "/users/")
		if login == "" || strings.Contains(login, "/") {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":    s.GitHubBotUserID,
			"login": login,
		})
	case r.Method == http.MethodPost && r.URL.Path == "/graphql":
		s.handleGraphQL(w, r)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/repos/"):
		s.handleGitHubREST(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (s *Sim) verifyGitHubJWT(r *http.Request) bool {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || tok == "" {
		return false
	}
	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		return false
	}
	headerJSON, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return false
	}
	var header struct {
		Alg string `json:"alg"`
	}
	if err := json.Unmarshal(headerJSON, &header); err != nil || header.Alg != "RS256" {
		return false
	}
	claimsJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims struct {
		Iss string `json:"iss"`
		Exp int64  `json:"exp"`
	}
	if err := json.Unmarshal(claimsJSON, &claims); err != nil {
		return false
	}
	if claims.Iss != s.GitHubAppID || claims.Exp <= time.Now().Unix() {
		return false
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return false
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	return rsa.VerifyPKCS1v15(s.ghPubKey, crypto.SHA256, digest[:], sig) == nil
}

func (s *Sim) handleGraphQL(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}

	// Distinguish GitHub GraphQL (repository pullRequests query) from Linear GraphQL.
	if strings.Contains(body.Query, "pullRequests(") {
		s.handleGitHubGraphQL(w, r, body.Variables)
		return
	}

	s.mu.Lock()
	if s.force401 {
		s.force401 = false
		s.mu.Unlock()
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	s.mu.Unlock()

	switch {
	case strings.Contains(body.Query, "viewer"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"viewer": map[string]any{"id": s.AppUserID}},
		})
	case strings.Contains(body.Query, "FetchIssue"):
		idOrKey, _ := body.Variables["id"].(string)
		s.mu.Lock()
		si := s.issues[idOrKey]
		if si == nil {
			si = s.issuesByID[idOrKey]
		}
		var iss *linear.Issue
		if si != nil {
			cp := si.issue
			iss = &cp
		}
		s.mu.Unlock()
		if iss == nil {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issue": nil}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"issue": encodeGraphQLIssue(iss)},
		})
	case strings.Contains(body.Query, "issueUpdate"):
		id, _ := body.Variables["id"].(string)
		stateID, _ := body.Variables["stateId"].(string)
		s.mu.Lock()
		si := s.issuesByID[id]
		if si == nil {
			si = s.issues[id]
		}
		ok := false
		if si != nil {
			for _, st := range defaultTeamStates {
				if st.ID == stateID {
					si.issue.State = st
					ok = true
					break
				}
			}
		}
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"issueUpdate": map[string]any{"success": ok}},
		})
	case strings.Contains(body.Query, "AgentSessionStatus"):
		id, _ := body.Variables["id"].(string)
		s.mu.Lock()
		_, exists := s.sessions[id]
		status := "active"
		var recentNodes []map[string]any
		if exists {
			acts := s.activities[id]
			if len(acts) > 0 {
				switch acts[len(acts)-1].Content["type"] {
				case "elicitation":
					status = "awaitingInput"
				case "response":
					status = "complete"
				case "error":
					status = "error"
				}
			}
			// Return up to 10 most recent activities newest-first, matching Linear's
			// agentSession.activities(first: 10) ordering.
			for i := len(acts) - 1; i >= 0 && len(recentNodes) < 10; i-- {
				a := acts[i]
				ephem := a.Ephemeral != nil && *a.Ephemeral
				tp, _ := a.Content["type"].(string)
				recentNodes = append(recentNodes, map[string]any{
					"ephemeral": ephem,
					"content":   map[string]any{"__typename": simActivityTypename(tp)},
				})
			}
			s.statusChecks[id]++
			s.notifyLocked()
		}
		s.mu.Unlock()
		if !exists {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{"agentSession": nil},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"agentSession": map[string]any{
					"status": status,
					"activities": map[string]any{
						"nodes": recentNodes,
					},
				},
			},
		})
	case strings.Contains(body.Query, "agentActivityCreate"):
		rawIn, _ := json.Marshal(body.Variables["input"])
		var in linear.ActivityInput
		_ = json.Unmarshal(rawIn, &in)
		actID := fmt.Sprintf("rec-act-%d", s.seq.Add(1))
		rec := RecordedActivity{
			ID:             actID,
			AgentSessionID: in.AgentSessionID,
			Content:        in.Content,
			Ephemeral:      in.Ephemeral,
			Signal:         in.Signal,
			SignalMetadata: in.SignalMetadata,
			Timestamp:      time.Now().UTC(),
		}
		s.mu.Lock()
		s.activities[in.AgentSessionID] = append(s.activities[in.AgentSessionID], rec)
		s.notifyLocked()
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"agentActivityCreate": map[string]any{
					"success":       true,
					"agentActivity": map[string]any{"id": actID},
				},
			},
		})
	case strings.Contains(body.Query, "agentSessionUpdate"):
		id, _ := body.Variables["id"].(string)
		var input struct {
			Plan []linear.PlanEntry `json:"plan"`
		}
		if rawIn, err := json.Marshal(body.Variables["input"]); err == nil {
			_ = json.Unmarshal(rawIn, &input)
		}
		if strings.TrimSpace(id) == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"message": "agentSessionUpdate requires non-empty id"}},
			})
			return
		}
		if err := linear.ValidatePlanEntries(input.Plan); err != nil {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errors": []map[string]any{{"message": err.Error()}},
			})
			return
		}
		entries := make([]linear.PlanEntry, len(input.Plan))
		copy(entries, input.Plan)
		s.mu.Lock()
		s.planUpdates[id] = append(s.planUpdates[id], RecordedPlanUpdate{
			AgentSessionID: id,
			Entries:        entries,
			Timestamp:      time.Now().UTC(),
		})
		s.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"agentSessionUpdate": map[string]any{
					"success":      true,
					"agentSession": map[string]any{"id": id},
				},
			},
		})
	default:
		http.Error(w, "unsupported graphql query", http.StatusBadRequest)
	}
}

func simActivityTypename(actType string) string {
	switch actType {
	case "thought":
		return "AgentActivityThoughtContent"
	case "action":
		return "AgentActivityActionContent"
	case "response":
		return "AgentActivityResponseContent"
	case "prompt":
		return "AgentActivityPromptContent"
	case "error":
		return "AgentActivityErrorContent"
	case "elicitation":
		return "AgentActivityElicitationContent"
	default:
		return ""
	}
}

func (s *Sim) checkGitHubAuthAndForce401(w http.ResponseWriter, r *http.Request) bool {
	tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || strings.TrimSpace(tok) == "" {
		w.WriteHeader(http.StatusUnauthorized)
		return false
	}
	s.mu.Lock()
	force := s.ghForce401
	if force {
		s.ghForce401 = false
	}
	s.mu.Unlock()
	if force {
		w.WriteHeader(http.StatusUnauthorized)
		return false
	}
	return true
}

func (s *Sim) handleGitHubREST(w http.ResponseWriter, r *http.Request) {
	if !s.checkGitHubAuthAndForce401(w, r) {
		return
	}
	// Expected: /repos/{owner}/{name}/pulls/{number}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/repos/"), "/")
	if len(parts) != 4 || parts[2] != "pulls" {
		http.NotFound(w, r)
		return
	}
	repo := parts[0] + "/" + parts[1]
	var num int
	_, _ = fmt.Sscanf(parts[3], "%d", &num)

	s.mu.Lock()
	pr, ok := s.ghPulls[repo][num]
	s.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"number": pr.Number,
		"head": map[string]any{
			"ref":  pr.HeadRef,
			"sha":  pr.HeadSHA,
			"repo": map[string]any{"full_name": pr.HeadRepo},
		},
		"base": map[string]any{"ref": pr.BaseRef},
	})
}

func (s *Sim) handleGitHubGraphQL(w http.ResponseWriter, r *http.Request, vars map[string]any) {
	if !s.checkGitHubAuthAndForce401(w, r) {
		return
	}
	owner, _ := vars["owner"].(string)
	name, _ := vars["name"].(string)
	base, _ := vars["base"].(string)
	repo := owner + "/" + name

	s.mu.Lock()
	var nodes []map[string]any
	for _, pr := range s.ghPulls[repo] {
		if base != "" && pr.BaseRef != base {
			continue
		}
		mergeable := pr.Mergeable
		mergeState := pr.MergeStateStatus
		for key, seq := range s.ghMergeSequence {
			if strings.Contains(strings.ToUpper(pr.HeadRef), strings.ToUpper(key)) && len(seq) > 0 {
				mergeable = seq[0]
				if len(seq) > 1 {
					s.ghMergeSequence[key] = seq[1:]
				}
				if mergeable == "CONFLICTING" {
					mergeState = "DIRTY"
				} else if mergeable == "MERGEABLE" {
					mergeState = "CLEAN"
				}
			}
		}
		nodes = append(nodes, map[string]any{
			"number":           pr.Number,
			"headRefName":      pr.HeadRef,
			"headRepository":   map[string]any{"nameWithOwner": pr.HeadRepo},
			"mergeable":        mergeable,
			"mergeStateStatus": mergeState,
		})
	}
	s.mu.Unlock()

	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": map[string]any{
			"repository": map[string]any{
				"pullRequests": map[string]any{
					"nodes": nodes,
				},
			},
		},
	})
}

func encodeGraphQLIssue(iss *linear.Issue) map[string]any {
	labels := make([]map[string]any, 0, len(iss.Labels))
	for _, l := range iss.Labels {
		labels = append(labels, map[string]any{"name": l})
	}
	children := make([]map[string]any, 0, len(iss.Children))
	for _, ch := range iss.Children {
		children = append(children, map[string]any{
			"id":         ch.ID,
			"identifier": ch.Identifier,
			"title":      ch.Title,
			"branchName": ch.BranchName,
			"state":      map[string]any{"name": ch.StateName, "type": ch.StateType},
		})
	}
	comments := make([]map[string]any, 0, len(iss.Comments))
	for _, cm := range iss.Comments {
		c := map[string]any{
			"id":        cm.ID,
			"body":      cm.Body,
			"createdAt": cm.CreatedAt,
			"user":      map[string]any{"name": cm.Author},
		}
		if cm.ParentID != "" {
			c["parent"] = map[string]any{"id": cm.ParentID}
		}
		comments = append(comments, c)
	}
	m := map[string]any{
		"id":          iss.ID,
		"identifier":  iss.Identifier,
		"title":       iss.Title,
		"description": iss.Description,
		"url":         iss.URL,
		"branchName":  iss.BranchName,
		"state":       iss.State,
		"team": map[string]any{
			"id":     iss.TeamID,
			"key":    iss.TeamKey,
			"states": map[string]any{"nodes": iss.TeamStates},
		},
		"labels":      map[string]any{"nodes": labels},
		"children":    map[string]any{"nodes": children},
		"comments":    map[string]any{"nodes": comments},
		"attachments": map[string]any{"nodes": iss.Attachments},
	}
	if iss.Assignee != nil {
		m["assignee"] = map[string]any{
			"id":   iss.Assignee.ID,
			"name": iss.Assignee.Name,
		}
	}
	if iss.ProjectName != "" {
		m["project"] = map[string]any{"name": iss.ProjectName}
	}
	if iss.Parent != nil {
		m["parent"] = map[string]any{
			"id":         iss.Parent.ID,
			"identifier": iss.Parent.Identifier,
			"title":      iss.Parent.Title,
			"branchName": iss.Parent.BranchName,
			"state":      map[string]any{"name": iss.Parent.StateName, "type": iss.Parent.StateType},
		}
	}
	return m
}

// InitBareGitRepo creates a local bare git repository seeded with an initial commit
// on main, for offline E2E tests and cmd/foregent-sim local drives.
func InitBareGitRepo(rootDir, name string) (string, error) {
	bare := filepath.Join(rootDir, name+".git")
	seed := filepath.Join(rootDir, name+"-seed")
	if err := os.MkdirAll(seed, 0o755); err != nil {
		return "", err
	}
	steps := [][]string{
		{"git", "init", "--bare", bare},
		{"git", "-C", seed, "init", "-b", "main"},
		{"git", "-C", seed, "config", "user.email", "sim@foregent.dev"},
		{"git", "-C", seed, "config", "user.name", "Foregent Sim"},
	}
	for _, args := range steps {
		if out, err := exec.Command(args[0], args[1:]...).CombinedOutput(); err != nil {
			return "", fmt.Errorf("%v: %w (%s)", args, err, string(out))
		}
	}
	if err := os.WriteFile(filepath.Join(seed, "README.md"), []byte("# "+name+"\n"), 0o644); err != nil {
		return "", err
	}
	commitSteps := [][]string{
		{"git", "-C", seed, "add", "."},
		{"git", "-C", seed, "commit", "-m", "Initial commit"},
		{"git", "-C", seed, "remote", "add", "origin", bare},
		{"git", "-C", seed, "push", "-u", "origin", "main"},
	}
	for _, args := range commitSteps {
		if out, err := exec.Command(args[0], args[1:]...).CombinedOutput(); err != nil {
			return "", fmt.Errorf("%v: %w (%s)", args, err, string(out))
		}
	}
	_ = os.RemoveAll(seed)
	return bare, nil
}
