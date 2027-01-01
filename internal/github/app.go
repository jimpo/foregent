package github

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	// Refresh proactively whenever <45m remains on a 60m installation token so
	// tokens injected into long-running Turns have 45–60m of runway.
	defaultTokenRefreshMargin = 45 * time.Minute
	jwtLifetime               = 9 * time.Minute
	jwtClockSkew              = 60 * time.Second
	githubAPIVersion          = "2022-11-28"
	maxInstallationPages      = 20
)

// BotIdentity holds the GitHub App's discovered bot login and git commit author identity.
type BotIdentity struct {
	Login          string // e.g. "foregent[bot]"
	UserID         int64
	GitAuthorName  string // e.g. "foregent[bot]"
	GitAuthorEmail string // e.g. "123456+foregent[bot]@users.noreply.github.com"
}

// AppAuthOptions configures a GitHub App authenticator.
type AppAuthOptions struct {
	APIURL         string // defaults to DefaultAPIURL
	AppID          string // required numeric GitHub App ID
	PrivateKeyPEM  string // required PKCS#1 or PKCS#8 RSA PEM (supports literal \n escapes)
	InstallationID int64  // optional override; 0 means auto-discover per repo owner
	HTTPClient     *http.Client
	Logger         *slog.Logger
}

type cachedToken struct {
	token         string
	expiresAt     time.Time
	refreshMargin time.Duration
}

// AppAuth mints GitHub App JWTs, caches per-owner installation tokens in memory,
// and discovers the App's bot identity.
type AppAuth struct {
	apiURL         string
	appID          string
	privateKey     *rsa.PrivateKey
	installationID int64
	httpClient     *http.Client
	logger         *slog.Logger
	now            func() time.Time
	refreshMargin  time.Duration

	mu                  sync.Mutex
	installations       map[string]int64
	installationsLoaded bool
	tokens              map[int64]cachedToken
	identity            *BotIdentity
}

// ParsePrivateKeyPEM parses a PKCS#1 or PKCS#8 RSA private key PEM string,
// normalizing literal "\n" escapes and CRLF line endings.
func ParsePrivateKeyPEM(raw string) (*rsa.PrivateKey, error) {
	s := strings.TrimSpace(raw)
	s = strings.ReplaceAll(s, `\n`, "\n")
	s = strings.ReplaceAll(s, "\r\n", "\n")
	s = strings.TrimSpace(s)

	block, _ := pem.Decode([]byte(s))
	if block == nil {
		return nil, fmt.Errorf("decode private key PEM: no valid PEM block found")
	}

	switch block.Type {
	case "RSA PRIVATE KEY":
		key, err := x509.ParsePKCS1PrivateKey(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse PKCS#1 private key: %w", err)
		}
		return key, nil
	case "PRIVATE KEY":
		return parsePKCS8RSAPrivateKey(block.Bytes)
	default:
		if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
			return key, nil
		}
		if key, err := parsePKCS8RSAPrivateKey(block.Bytes); err == nil {
			return key, nil
		}
		return nil, fmt.Errorf("unsupported private key PEM block type %q", block.Type)
	}
}

func parsePKCS8RSAPrivateKey(der []byte) (*rsa.PrivateKey, error) {
	parsed, err := x509.ParsePKCS8PrivateKey(der)
	if err != nil {
		return nil, fmt.Errorf("parse PKCS#8 private key: %w", err)
	}
	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("private key is %T, expected *rsa.PrivateKey", parsed)
	}
	return rsaKey, nil
}

// NewAppAuth validates options and constructs an AppAuth.
func NewAppAuth(opts AppAuthOptions) (*AppAuth, error) {
	appID := strings.TrimSpace(opts.AppID)
	parsedID, err := strconv.ParseInt(appID, 10, 64)
	if err != nil || parsedID <= 0 {
		return nil, fmt.Errorf("invalid GitHub App ID: must be a positive integer")
	}
	if opts.InstallationID < 0 {
		return nil, fmt.Errorf("invalid GitHub App installation ID %d: must be >= 0", opts.InstallationID)
	}
	key, err := ParsePrivateKeyPEM(opts.PrivateKeyPEM)
	if err != nil {
		return nil, err
	}

	apiURL := strings.TrimSpace(opts.APIURL)
	if apiURL == "" {
		apiURL = DefaultAPIURL
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &AppAuth{
		apiURL:         strings.TrimRight(apiURL, "/"),
		appID:          appID,
		privateKey:     key,
		installationID: opts.InstallationID,
		httpClient:     httpClient,
		logger:         logger,
		now:            time.Now,
		refreshMargin:  defaultTokenRefreshMargin,
		installations:  make(map[string]int64),
		tokens:         make(map[int64]cachedToken),
	}, nil
}

func (a *AppAuth) mintJWT() (string, error) {
	headerBytes, err := json.Marshal(struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}{
		Alg: "RS256",
		Typ: "JWT",
	})
	if err != nil {
		return "", fmt.Errorf("marshal JWT header: %w", err)
	}

	nowSec := a.now().Unix()
	claimsBytes, err := json.Marshal(struct {
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
		Iss string `json:"iss"`
	}{
		Iat: nowSec - int64(jwtClockSkew.Seconds()),
		Exp: nowSec + int64(jwtLifetime.Seconds()),
		Iss: a.appID,
	})
	if err != nil {
		return "", fmt.Errorf("marshal JWT claims: %w", err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerBytes) + "." + base64.RawURLEncoding.EncodeToString(claimsBytes)
	digest := sha256.Sum256([]byte(signingInput))
	sig, err := rsa.SignPKCS1v15(rand.Reader, a.privateKey, crypto.SHA256, digest[:])
	if err != nil {
		return "", fmt.Errorf("sign JWT: %w", err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// BotIdentity discovers and caches the GitHub App's bot login, user ID, and git author identity.
func (a *AppAuth) BotIdentity(ctx context.Context) (BotIdentity, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.identity != nil {
		return *a.identity, nil
	}

	jwt, err := a.mintJWT()
	if err != nil {
		return BotIdentity{}, err
	}

	status, body, err := a.doRequest(ctx, http.MethodGet, "/app", jwt, 1<<20)
	if err != nil {
		return BotIdentity{}, fmt.Errorf("get github app metadata: %w", err)
	}
	if status != http.StatusOK {
		return BotIdentity{}, fmt.Errorf("github GET /app HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}

	var appResp struct {
		Slug string `json:"slug"`
	}
	if err := json.Unmarshal(body, &appResp); err != nil {
		return BotIdentity{}, fmt.Errorf("decode github /app response: %w", err)
	}
	if appResp.Slug == "" {
		return BotIdentity{}, fmt.Errorf("github /app response missing slug")
	}

	botLogin := appResp.Slug + "[bot]"
	instTok := a.anyInstallationTokenLocked(ctx)

	userPath := "/users/" + url.PathEscape(botLogin)
	status, body, err = a.doRequest(ctx, http.MethodGet, userPath, instTok, 1<<20)
	if err != nil {
		return BotIdentity{}, fmt.Errorf("get github bot user %s: %w", botLogin, err)
	}
	if status != http.StatusOK {
		return BotIdentity{}, fmt.Errorf("github GET /users/%s HTTP %d: %s", botLogin, status, strings.TrimSpace(string(body)))
	}

	var userResp struct {
		ID    int64  `json:"id"`
		Login string `json:"login"`
	}
	if err := json.Unmarshal(body, &userResp); err != nil {
		return BotIdentity{}, fmt.Errorf("decode github bot user response: %w", err)
	}
	if userResp.ID <= 0 {
		return BotIdentity{}, fmt.Errorf("github bot user %s response missing positive id", botLogin)
	}

	id := BotIdentity{
		Login:          botLogin,
		UserID:         userResp.ID,
		GitAuthorName:  botLogin,
		GitAuthorEmail: fmt.Sprintf("%d+%s@users.noreply.github.com", userResp.ID, botLogin),
	}
	a.identity = &id
	return id, nil
}

// GitIdentity returns the GitHub App's git commit author name and email.
func (a *AppAuth) GitIdentity(ctx context.Context) (name, email string, err error) {
	id, err := a.BotIdentity(ctx)
	if err != nil {
		return "", "", err
	}
	return id.GitAuthorName, id.GitAuthorEmail, nil
}

// InstallationToken returns a cached or newly minted installation access token
// for owner, refreshing proactively when less than the refresh margin remains.
func (a *AppAuth) InstallationToken(ctx context.Context, owner string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	instID, err := a.resolveInstallationIDLocked(ctx, owner)
	if err != nil {
		return "", err
	}
	return a.tokenForInstallationLocked(ctx, instID)
}

// RefreshAfter401 invalidates failedToken if it is still cached for owner's
// installation and fetches a fresh installation access token.
func (a *AppAuth) RefreshAfter401(ctx context.Context, owner, failedToken string) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	instID, err := a.resolveInstallationIDLocked(ctx, owner)
	if err != nil {
		return "", err
	}
	if ct, ok := a.tokens[instID]; ok && ct.token != "" && ct.token != failedToken && a.now().Add(ct.refreshMargin).Before(ct.expiresAt) {
		return ct.token, nil
	}
	delete(a.tokens, instID)
	return a.tokenForInstallationLocked(ctx, instID)
}

func (a *AppAuth) anyInstallationTokenLocked(ctx context.Context) string {
	if a.installationID > 0 {
		tok, err := a.tokenForInstallationLocked(ctx, a.installationID)
		if err != nil {
			a.logger.Warn("failed to mint github installation token for bot identity lookup; falling back to unauthenticated request", "err", err)
			return ""
		}
		return tok
	}

	if !a.installationsLoaded {
		if err := a.loadInstallationsLocked(ctx); err != nil {
			a.logger.Warn("failed to list github app installations for bot identity lookup; falling back to unauthenticated request", "err", err)
			return ""
		}
	}

	var lowestID int64
	for _, id := range a.installations {
		if id > 0 && (lowestID == 0 || id < lowestID) {
			lowestID = id
		}
	}
	if lowestID == 0 {
		return ""
	}
	tok, err := a.tokenForInstallationLocked(ctx, lowestID)
	if err != nil {
		a.logger.Warn("failed to mint github installation token for bot identity lookup; falling back to unauthenticated request", "err", err)
		return ""
	}
	return tok
}

func (a *AppAuth) resolveInstallationIDLocked(ctx context.Context, owner string) (int64, error) {
	if a.installationID > 0 {
		return a.installationID, nil
	}

	ownerKey := strings.ToLower(strings.TrimSpace(owner))
	if ownerKey == "" {
		return 0, fmt.Errorf("repository owner is required to resolve GitHub App installation")
	}

	if id, ok := a.installations[ownerKey]; ok {
		return id, nil
	}
	if err := a.loadInstallationsLocked(ctx); err != nil {
		return 0, err
	}
	if id, ok := a.installations[ownerKey]; ok {
		return id, nil
	}
	return 0, fmt.Errorf("no GitHub App installation found for owner %q", owner)
}

func (a *AppAuth) loadInstallationsLocked(ctx context.Context) error {
	jwt, err := a.mintJWT()
	if err != nil {
		return err
	}

	loaded := make(map[string]int64)
	for page := 1; page <= maxInstallationPages; page++ {
		path := fmt.Sprintf("/app/installations?per_page=100&page=%d", page)
		status, body, err := a.doRequest(ctx, http.MethodGet, path, jwt, 1<<20)
		if err != nil {
			return fmt.Errorf("list github app installations: %w", err)
		}
		if status != http.StatusOK {
			return fmt.Errorf("github GET %s HTTP %d: %s", path, status, strings.TrimSpace(string(body)))
		}

		var items []struct {
			ID      int64 `json:"id"`
			Account struct {
				Login string `json:"login"`
			} `json:"account"`
		}
		if err := json.Unmarshal(body, &items); err != nil {
			return fmt.Errorf("decode github app installations: %w", err)
		}

		for _, item := range items {
			login := strings.ToLower(strings.TrimSpace(item.Account.Login))
			if login != "" && item.ID > 0 {
				loaded[login] = item.ID
			}
		}
		if len(items) < 100 {
			break
		}
	}

	a.installations = loaded
	a.installationsLoaded = true
	return nil
}

func (a *AppAuth) tokenForInstallationLocked(ctx context.Context, instID int64) (string, error) {
	if ct, ok := a.tokens[instID]; ok && ct.token != "" && a.now().Add(ct.refreshMargin).Before(ct.expiresAt) {
		return ct.token, nil
	}

	jwt, err := a.mintJWT()
	if err != nil {
		return "", err
	}

	path := fmt.Sprintf("/app/installations/%d/access_tokens", instID)
	status, body, err := a.doRequest(ctx, http.MethodPost, path, jwt, 64<<10)
	if err != nil {
		return "", fmt.Errorf("request github installation token: %w", err)
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return "", fmt.Errorf("github POST %s HTTP %d: %s", path, status, strings.TrimSpace(string(body)))
	}

	var parsed struct {
		Token     string `json:"token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("decode github installation token response: %w", err)
	}
	if parsed.Token == "" {
		return "", fmt.Errorf("github installation token response missing token")
	}

	now := a.now()
	var expiresAt time.Time
	if strings.TrimSpace(parsed.ExpiresAt) == "" {
		expiresAt = now.Add(60 * time.Minute)
	} else {
		expiresAt, err = time.Parse(time.RFC3339, parsed.ExpiresAt)
		if err != nil {
			return "", fmt.Errorf("parse github installation token expires_at: %w", err)
		}
	}

	ttl := expiresAt.Sub(now)
	margin := a.refreshMargin
	if ttl <= margin {
		margin = ttl / 4
	}
	if margin < 0 {
		margin = 0
	}

	a.tokens[instID] = cachedToken{
		token:         parsed.Token,
		expiresAt:     expiresAt,
		refreshMargin: margin,
	}
	a.logger.Debug("minted github installation token", "installation_id", instID, "expires_at", expiresAt.UTC().Format(time.RFC3339))
	return parsed.Token, nil
}

func (a *AppAuth) doRequest(ctx context.Context, method, path, bearer string, maxBytes int64) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, a.apiURL+path, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", githubAPIVersion)
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, body, nil
}
