package linear

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	DefaultAPIURL = "https://api.linear.app"
	// Refresh proactively at least 24 hours before expiry so tokens injected into
	// long-running Turns remain valid for the entire Turn.
	defaultRefreshMargin = 24 * time.Hour
)

// TokenProvider caches a Linear OAuth client_credentials Bearer token in memory
// and coalesces concurrent refreshes.
type TokenProvider struct {
	apiURL        string
	clientID      string
	clientSecret  string
	httpClient    *http.Client
	Logger        *slog.Logger
	now           func() time.Time
	refreshMargin time.Duration

	mu        sync.Mutex
	token     string
	expiresAt time.Time
}

func (p *TokenProvider) log() *slog.Logger {
	if p != nil && p.Logger != nil {
		return p.Logger
	}
	return slog.New(slog.DiscardHandler)
}

// NewTokenProvider constructs a TokenProvider against apiURL (defaulting to DefaultAPIURL).
func NewTokenProvider(apiURL, clientID, clientSecret string, httpClient *http.Client) *TokenProvider {
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &TokenProvider{
		apiURL:        strings.TrimRight(apiURL, "/"),
		clientID:      clientID,
		clientSecret:  clientSecret,
		httpClient:    httpClient,
		now:           time.Now,
		refreshMargin: defaultRefreshMargin,
	}
}

// Token returns a valid OAuth access token, refreshing proactively before expiry.
func (p *TokenProvider) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.token != "" && p.now().Add(p.refreshMargin).Before(p.expiresAt) {
		return p.token, nil
	}
	return p.refreshLocked(ctx)
}

// RefreshAfter401 invalidates failedToken if it is still the cached token and fetches a fresh one.
func (p *TokenProvider) RefreshAfter401(ctx context.Context, failedToken string) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.token != "" && p.token != failedToken && p.now().Add(p.refreshMargin).Before(p.expiresAt) {
		return p.token, nil
	}
	p.token = ""
	p.expiresAt = time.Time{}
	return p.refreshLocked(ctx)
}

func (p *TokenProvider) refreshLocked(ctx context.Context) (string, error) {
	form := url.Values{
		"grant_type":    {"client_credentials"},
		"client_id":     {p.clientID},
		"client_secret": {p.clientSecret},
		"scope":         {"read,write,app:assignable,app:mentionable"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.apiURL+"/oauth/token", strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("build oauth token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("request linear oauth token: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return "", fmt.Errorf("read linear oauth response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("linear oauth token HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode linear oauth response: %w", err)
	}
	if parsed.AccessToken == "" {
		return "", fmt.Errorf("linear oauth response missing access_token")
	}
	ttl := time.Duration(parsed.ExpiresIn) * time.Second
	if ttl <= 0 {
		// Default to 30 days if server omits expires_in.
		ttl = 30 * 24 * time.Hour
	}
	p.token = parsed.AccessToken
	p.expiresAt = p.now().Add(ttl)
	// If the server issued a short-lived token (e.g. in tests), scale margin so we don't thrash.
	if ttl <= 2*p.refreshMargin {
		p.refreshMargin = ttl / 4
	}
	p.log().Debug("refreshed linear oauth token", "expires_in", ttl.Round(time.Second))
	return p.token, nil
}
