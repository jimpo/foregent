package linear

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// HTTPError represents a non-200 HTTP response from Linear.
type HTTPError struct {
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("linear graphql HTTP %d: %s", e.StatusCode, e.Body)
}

// IsRetryable reports whether err is a transient network error, 429, 5xx, or Linear RATELIMITED.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if strings.Contains(msg, "RATELIMITED") {
		return true
	}
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.StatusCode == http.StatusTooManyRequests || httpErr.StatusCode >= 500
	}
	if strings.Contains(msg, "linear graphql error:") || strings.Contains(msg, "returned success=false") {
		return false
	}
	return true
}

// Client calls Linear's GraphQL API using a TokenProvider with single-retry 401 refresh.
type Client struct {
	apiURL     string
	tokens     *TokenProvider
	httpClient *http.Client
	Logger     *slog.Logger

	viewerMu sync.Mutex
	viewerID string
}

func (c *Client) log() *slog.Logger {
	if c != nil && c.Logger != nil {
		return c.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// NewClient creates a Linear GraphQL client.
func NewClient(apiURL string, tokens *TokenProvider, httpClient *http.Client) *Client {
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 20 * time.Second}
	}
	return &Client{
		apiURL:     strings.TrimRight(apiURL, "/"),
		tokens:     tokens,
		httpClient: httpClient,
	}
}

// BearerToken returns the raw OAuth access token (for injecting into Turn env).
func (c *Client) BearerToken(ctx context.Context) (string, error) {
	return c.tokens.Token(ctx)
}

// WorkflowState models a Linear team workflow state.
type WorkflowState struct {
	ID       string  `json:"id"`
	Name     string  `json:"name"`
	Type     string  `json:"type"`
	Position float64 `json:"position"`
}

// Comment models a Linear Issue comment.
type Comment struct {
	ID        string `json:"id"`
	Body      string `json:"body"`
	CreatedAt string `json:"createdAt"`
	Author    string `json:"author"`
	ParentID  string `json:"parentId,omitempty"`
}

// Attachment models a Linear Issue attachment (e.g. linked PR or file).
type Attachment struct {
	Title string `json:"title"`
	URL   string `json:"url"`
}

// IssueSummary is a compact parent/child reference on an Issue.
type IssueSummary struct {
	ID         string `json:"id"`
	Identifier string `json:"identifier"`
	Title      string `json:"title,omitempty"`
	BranchName string `json:"branchName,omitempty"`
	StateName  string `json:"stateName,omitempty"`
	StateType  string `json:"stateType,omitempty"`
}

// User models a Linear user reference (e.g. an Issue assignee).
type User struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// Issue is the hydrated Linear Issue snapshot used for routing and prompts.
type Issue struct {
	ID          string          `json:"id"`
	Identifier  string          `json:"identifier"`
	Title       string          `json:"title"`
	Description string          `json:"description"`
	URL         string          `json:"url"`
	BranchName  string          `json:"branchName"`
	State       WorkflowState   `json:"state"`
	Assignee    *User           `json:"assignee,omitempty"`
	TeamID      string          `json:"teamId"`
	TeamKey     string          `json:"teamKey"`
	TeamStates  []WorkflowState `json:"teamStates,omitempty"`
	ProjectName string          `json:"projectName,omitempty"`
	Labels      []string        `json:"labels,omitempty"`
	Parent      *IssueSummary   `json:"parent,omitempty"`
	Children    []IssueSummary  `json:"children,omitempty"`
	Comments    []Comment       `json:"comments,omitempty"`
	Attachments []Attachment    `json:"attachments,omitempty"`
}

// ActivityInput is the payload for Linear's agentActivityCreate mutation.
type ActivityInput struct {
	AgentSessionID string         `json:"agentSessionId"`
	Content        map[string]any `json:"content"`
	Ephemeral      *bool          `json:"ephemeral,omitempty"`
	Signal         string         `json:"signal,omitempty"`
	SignalMetadata map[string]any `json:"signalMetadata,omitempty"`
}

const (
	PlanStatusPending    = "pending"
	PlanStatusInProgress = "inProgress"
	PlanStatusCompleted  = "completed"
	PlanStatusCanceled   = "canceled"
)

// PlanEntry is a single checklist item in a Linear AgentSession plan.
type PlanEntry struct {
	Content string `json:"content"`
	Status  string `json:"status"`
}

// ValidatePlanEntries validates Linear's AgentSession plan constraints (1-100
// entries, non-empty content <= 10,000 runes, and valid status).
func ValidatePlanEntries(entries []PlanEntry) error {
	if len(entries) == 0 {
		return fmt.Errorf("plan must contain at least 1 entry")
	}
	if len(entries) > 100 {
		return fmt.Errorf("plan must contain at most 100 entries (got %d)", len(entries))
	}
	for i, e := range entries {
		if strings.TrimSpace(e.Content) == "" {
			return fmt.Errorf("plan entry %d content must not be empty", i)
		}
		if utf8.RuneCountInString(e.Content) > 10000 {
			return fmt.Errorf("plan entry %d content exceeds 10000 characters", i)
		}
		switch e.Status {
		case PlanStatusPending, PlanStatusInProgress, PlanStatusCompleted, PlanStatusCanceled:
		default:
			return fmt.Errorf("plan entry %d has invalid status %q (want pending, inProgress, completed, or canceled)", i, e.Status)
		}
	}
	return nil
}

// GraphQL executes a GraphQL request with automatic 401 refresh and single retry.
func (c *Client) GraphQL(ctx context.Context, query string, variables map[string]any, out any) error {
	tok, err := c.tokens.Token(ctx)
	if err != nil {
		return err
	}
	status, body, err := doRawGraphQL(ctx, c.httpClient, c.apiURL, "Bearer "+tok, query, variables)
	if err != nil {
		return err
	}
	if status == http.StatusUnauthorized {
		c.log().Debug("linear graphql returned 401; refreshing OAuth token")
		tok, err = c.tokens.RefreshAfter401(ctx, tok)
		if err != nil {
			return fmt.Errorf("refresh after 401: %w", err)
		}
		status, body, err = doRawGraphQL(ctx, c.httpClient, c.apiURL, "Bearer "+tok, query, variables)
		if err != nil {
			return err
		}
	}
	return decodeGraphQLResponse(status, body, out)
}

func doRawGraphQL(ctx context.Context, httpClient *http.Client, apiURL, authHeader, query string, variables map[string]any) (int, []byte, error) {
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	payload, err := json.Marshal(map[string]any{
		"query":     query,
		"variables": variables,
	})
	if err != nil {
		return 0, nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(apiURL, "/")+"/graphql", bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", authHeader)
	req.Header.Set("Content-Type", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("post linear graphql: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return 0, nil, fmt.Errorf("read linear graphql body: %w", err)
	}
	return resp.StatusCode, body, nil
}

func decodeGraphQLResponse(status int, body []byte, out any) error {
	if status != http.StatusOK {
		return &HTTPError{StatusCode: status, Body: strings.TrimSpace(string(body))}
	}
	var env struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		return fmt.Errorf("decode linear graphql response: %w", err)
	}
	if len(env.Errors) > 0 {
		msgs := make([]string, len(env.Errors))
		for i, e := range env.Errors {
			msgs[i] = e.Message
		}
		return fmt.Errorf("linear graphql error: %s", strings.Join(msgs, "; "))
	}
	if out != nil && len(env.Data) > 0 {
		if err := json.Unmarshal(env.Data, out); err != nil {
			return fmt.Errorf("decode linear graphql data: %w", err)
		}
	}
	return nil
}

// ViewerID fetches and caches the authenticated app's Linear user ID (viewer.id).
func (c *Client) ViewerID(ctx context.Context) (string, error) {
	c.viewerMu.Lock()
	if c.viewerID != "" {
		id := c.viewerID
		c.viewerMu.Unlock()
		return id, nil
	}
	c.viewerMu.Unlock()

	var resp struct {
		Viewer struct {
			ID string `json:"id"`
		} `json:"viewer"`
	}
	if err := c.GraphQL(ctx, `query Viewer { viewer { id } }`, nil, &resp); err != nil {
		return "", err
	}
	if resp.Viewer.ID == "" {
		return "", fmt.Errorf("linear viewer.id is empty")
	}
	c.viewerMu.Lock()
	c.viewerID = resp.Viewer.ID
	c.viewerMu.Unlock()
	return resp.Viewer.ID, nil
}

const fetchIssueQuery = `
query FetchIssue($id: String!) {
  issue(id: $id) {
    id
    identifier
    title
    description
    url
    branchName
    state { id name type position }
    assignee { id name }
    team {
      id
      key
      states { nodes { id name type position } }
    }
    project { name }
    labels { nodes { name } }
    parent { id identifier title branchName state { name type } }
    children(first: 25) { nodes { id identifier title branchName state { name type } } }
    comments(first: 30) {
      nodes {
        id
        body
        createdAt
        user { name }
        parent { id }
      }
    }
    attachments(first: 20) {
      nodes { title url }
    }
  }
}
`

// FetchIssue hydrates a Linear Issue by UUID or identifier (e.g. "JIM-42").
func (c *Client) FetchIssue(ctx context.Context, idOrKey string) (*Issue, error) {
	var raw struct {
		Issue *struct {
			ID          string        `json:"id"`
			Identifier  string        `json:"identifier"`
			Title       string        `json:"title"`
			Description string        `json:"description"`
			URL         string        `json:"url"`
			BranchName  string        `json:"branchName"`
			State       WorkflowState `json:"state"`
			Assignee    *User         `json:"assignee"`
			Team        struct {
				ID     string `json:"id"`
				Key    string `json:"key"`
				States struct {
					Nodes []WorkflowState `json:"nodes"`
				} `json:"states"`
			} `json:"team"`
			Project *struct {
				Name string `json:"name"`
			} `json:"project"`
			Labels struct {
				Nodes []struct {
					Name string `json:"name"`
				} `json:"nodes"`
			} `json:"labels"`
			Parent *struct {
				ID         string `json:"id"`
				Identifier string `json:"identifier"`
				Title      string `json:"title"`
				BranchName string `json:"branchName"`
				State      struct {
					Name string `json:"name"`
					Type string `json:"type"`
				} `json:"state"`
			} `json:"parent"`
			Children struct {
				Nodes []struct {
					ID         string `json:"id"`
					Identifier string `json:"identifier"`
					Title      string `json:"title"`
					BranchName string `json:"branchName"`
					State      struct {
						Name string `json:"name"`
						Type string `json:"type"`
					} `json:"state"`
				} `json:"nodes"`
			} `json:"children"`
			Comments struct {
				Nodes []struct {
					ID        string `json:"id"`
					Body      string `json:"body"`
					CreatedAt string `json:"createdAt"`
					User      *struct {
						Name string `json:"name"`
					} `json:"user"`
					Parent *struct {
						ID string `json:"id"`
					} `json:"parent"`
				} `json:"nodes"`
			} `json:"comments"`
			Attachments struct {
				Nodes []Attachment `json:"nodes"`
			} `json:"attachments"`
		} `json:"issue"`
	}
	if err := c.GraphQL(ctx, fetchIssueQuery, map[string]any{"id": idOrKey}, &raw); err != nil {
		return nil, err
	}
	if raw.Issue == nil {
		return nil, fmt.Errorf("linear issue %q not found", idOrKey)
	}
	ri := raw.Issue
	issue := &Issue{
		ID:          ri.ID,
		Identifier:  ri.Identifier,
		Title:       ri.Title,
		Description: ri.Description,
		URL:         ri.URL,
		BranchName:  ri.BranchName,
		State:       ri.State,
		TeamID:      ri.Team.ID,
		TeamKey:     ri.Team.Key,
		TeamStates:  ri.Team.States.Nodes,
		Attachments: ri.Attachments.Nodes,
	}
	if ri.Assignee != nil && (ri.Assignee.ID != "" || ri.Assignee.Name != "") {
		issue.Assignee = &User{
			ID:   ri.Assignee.ID,
			Name: ri.Assignee.Name,
		}
	}
	if ri.Project != nil {
		issue.ProjectName = ri.Project.Name
	}
	for _, l := range ri.Labels.Nodes {
		if l.Name != "" {
			issue.Labels = append(issue.Labels, l.Name)
		}
	}
	if ri.Parent != nil {
		issue.Parent = &IssueSummary{
			ID:         ri.Parent.ID,
			Identifier: ri.Parent.Identifier,
			Title:      ri.Parent.Title,
			BranchName: ri.Parent.BranchName,
			StateName:  ri.Parent.State.Name,
			StateType:  ri.Parent.State.Type,
		}
	}
	for _, ch := range ri.Children.Nodes {
		issue.Children = append(issue.Children, IssueSummary{
			ID:         ch.ID,
			Identifier: ch.Identifier,
			Title:      ch.Title,
			BranchName: ch.BranchName,
			StateName:  ch.State.Name,
			StateType:  ch.State.Type,
		})
	}
	for _, cm := range ri.Comments.Nodes {
		author := ""
		if cm.User != nil {
			author = cm.User.Name
		}
		parentID := ""
		if cm.Parent != nil {
			parentID = cm.Parent.ID
		}
		issue.Comments = append(issue.Comments, Comment{
			ID:        cm.ID,
			Body:      cm.Body,
			CreatedAt: cm.CreatedAt,
			Author:    author,
			ParentID:  parentID,
		})
	}
	return issue, nil
}

// FirstStartedState returns the lowest-position workflow state with type == "started".
func FirstStartedState(states []WorkflowState) (WorkflowState, bool) {
	var started []WorkflowState
	for _, s := range states {
		if s.Type == "started" {
			started = append(started, s)
		}
	}
	if len(started) == 0 {
		return WorkflowState{}, false
	}
	sort.Slice(started, func(i, j int) bool {
		if started[i].Position != started[j].Position {
			return started[i].Position < started[j].Position
		}
		return started[i].Name < started[j].Name
	})
	return started[0], true
}

// IsPreStartedState reports whether a workflow state type is eligible to be moved
// to "started" on delegation.
func IsPreStartedState(stateType string) bool {
	switch stateType {
	case "triage", "backlog", "unstarted":
		return true
	default:
		return false
	}
}

// IsTerminalState reports whether a workflow state type is terminal.
func IsTerminalState(stateType string) bool {
	return stateType == "completed" || stateType == "canceled"
}

// UpdateIssueState moves an Issue to stateID.
func (c *Client) UpdateIssueState(ctx context.Context, issueID, stateID string) error {
	var resp struct {
		IssueUpdate struct {
			Success bool `json:"success"`
		} `json:"issueUpdate"`
	}
	err := c.GraphQL(ctx, `
mutation UpdateIssueState($id: String!, $stateId: String!) {
  issueUpdate(id: $id, input: { stateId: $stateId }) { success }
}`, map[string]any{"id": issueID, "stateId": stateID}, &resp)
	if err != nil {
		return err
	}
	if !resp.IssueUpdate.Success {
		return fmt.Errorf("issueUpdate(%s) returned success=false", issueID)
	}
	return nil
}

// AgentSessionStatus returns the effective Linear status for an AgentSession
// (e.g. "active", "awaitingInput", "complete", "error"). If Linear's top-level
// status was flipped away from "awaitingInput" by a racing ephemeral activity,
// inspecting the latest non-ephemeral activity still reports "awaitingInput"
// when the most recent durable activity is an elicitation.
func (c *Client) AgentSessionStatus(ctx context.Context, sessionID string) (string, error) {
	var resp struct {
		AgentSession *struct {
			Status     string `json:"status"`
			Activities *struct {
				Nodes []struct {
					Ephemeral bool `json:"ephemeral"`
					Content   struct {
						Typename string `json:"__typename"`
					} `json:"content"`
				} `json:"nodes"`
			} `json:"activities"`
		} `json:"agentSession"`
	}
	err := c.GraphQL(ctx, `
query AgentSessionStatus($id: String!) {
  agentSession(id: $id) {
    status
    activities(first: 10) {
      nodes {
        ephemeral
        content { __typename }
      }
    }
  }
}`, map[string]any{"id": sessionID}, &resp)
	if err != nil {
		return "", err
	}
	if resp.AgentSession == nil {
		return "", nil
	}
	if resp.AgentSession.Status == "awaitingInput" {
		return "awaitingInput", nil
	}
	if resp.AgentSession.Activities != nil {
		for _, node := range resp.AgentSession.Activities.Nodes {
			if node.Ephemeral {
				continue
			}
			if node.Content.Typename == "AgentActivityElicitationContent" {
				c.log().Debug("inferred awaitingInput from latest durable elicitation activity",
					"session", sessionID, "reported_status", resp.AgentSession.Status)
				return "awaitingInput", nil
			}
			break
		}
	}
	return resp.AgentSession.Status, nil
}

const createAgentActivityMutation = `
mutation CreateAgentActivity($input: AgentActivityCreateInput!) {
  agentActivityCreate(input: $input) {
    success
    agentActivity { id }
  }
}`

const updateAgentSessionPlanMutation = `
mutation UpdateAgentSessionPlan($id: String!, $input: AgentSessionUpdateInput!) {
  agentSessionUpdate(id: $id, input: $input) {
    success
    agentSession { id }
  }
}`

// PostAgentActivity posts a single AgentActivity using a verbatim Authorization
// header value (e.g. "Bearer <oauth_token>" or a raw Linear API key), matching
// linearis behavior for worker-side subprocess calls.
func PostAgentActivity(ctx context.Context, apiURL, authHeader string, in ActivityInput, httpClient *http.Client) (string, error) {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	status, body, err := doRawGraphQL(ctx, httpClient, apiURL, authHeader, createAgentActivityMutation, map[string]any{"input": in})
	if err != nil {
		return "", err
	}
	var resp struct {
		AgentActivityCreate struct {
			Success       bool `json:"success"`
			AgentActivity *struct {
				ID string `json:"id"`
			} `json:"agentActivity"`
		} `json:"agentActivityCreate"`
	}
	if err := decodeGraphQLResponse(status, body, &resp); err != nil {
		return "", err
	}
	if !resp.AgentActivityCreate.Success {
		return "", fmt.Errorf("agentActivityCreate returned success=false")
	}
	if resp.AgentActivityCreate.AgentActivity != nil {
		return resp.AgentActivityCreate.AgentActivity.ID, nil
	}
	return "", nil
}

// UpdateAgentSessionPlan replaces the checklist plan on a Linear AgentSession
// using a verbatim Authorization header value, matching PostAgentActivity.
func UpdateAgentSessionPlan(ctx context.Context, apiURL, authHeader, sessionID string, entries []PlanEntry, httpClient *http.Client) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return fmt.Errorf("sessionID must not be empty")
	}
	if err := ValidatePlanEntries(entries); err != nil {
		return err
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	status, body, err := doRawGraphQL(ctx, httpClient, apiURL, authHeader, updateAgentSessionPlanMutation, map[string]any{
		"id":    sessionID,
		"input": map[string]any{"plan": entries},
	})
	if err != nil {
		return err
	}
	var resp struct {
		AgentSessionUpdate struct {
			Success bool `json:"success"`
		} `json:"agentSessionUpdate"`
	}
	if err := decodeGraphQLResponse(status, body, &resp); err != nil {
		return err
	}
	if !resp.AgentSessionUpdate.Success {
		return fmt.Errorf("agentSessionUpdate returned success=false")
	}
	return nil
}

// CreateAgentActivity posts a single AgentActivity to Linear.
func (c *Client) CreateAgentActivity(ctx context.Context, in ActivityInput) (string, error) {
	var resp struct {
		AgentActivityCreate struct {
			Success       bool `json:"success"`
			AgentActivity *struct {
				ID string `json:"id"`
			} `json:"agentActivity"`
		} `json:"agentActivityCreate"`
	}
	err := c.GraphQL(ctx, createAgentActivityMutation, map[string]any{"input": in}, &resp)
	if err != nil {
		return "", err
	}
	if !resp.AgentActivityCreate.Success {
		return "", fmt.Errorf("agentActivityCreate returned success=false")
	}
	if resp.AgentActivityCreate.AgentActivity != nil {
		return resp.AgentActivityCreate.AgentActivity.ID, nil
	}
	return "", nil
}
