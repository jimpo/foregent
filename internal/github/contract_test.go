//go:build contract

package github

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Opt-in live GitHub App auth + GraphQL schema smoke test.
// Run: GITHUB_APP_ID=... GITHUB_APP_PRIVATE_KEY_FILE=... GITHUB_TEST_REPO=owner/name go test -tags=contract -v ./internal/github
func TestGitHubContract_MergeabilityGraphQL(t *testing.T) {
	appID := strings.TrimSpace(os.Getenv("GITHUB_APP_ID"))
	keyPEM := os.Getenv("GITHUB_APP_PRIVATE_KEY")
	if strings.TrimSpace(keyPEM) == "" {
		if keyFile := strings.TrimSpace(os.Getenv("GITHUB_APP_PRIVATE_KEY_FILE")); keyFile != "" {
			data, err := os.ReadFile(keyFile)
			if err != nil {
				t.Fatalf("read GITHUB_APP_PRIVATE_KEY_FILE: %v", err)
			}
			keyPEM = string(data)
		}
	}
	repo := strings.TrimSpace(os.Getenv("GITHUB_TEST_REPO"))
	if appID == "" || strings.TrimSpace(keyPEM) == "" || repo == "" {
		t.Skip("set GITHUB_APP_ID, GITHUB_APP_PRIVATE_KEY (or GITHUB_APP_PRIVATE_KEY_FILE), and GITHUB_TEST_REPO to run live GitHub contract test")
	}

	var instID int64
	if rawInst := strings.TrimSpace(os.Getenv("GITHUB_INSTALLATION_ID")); rawInst != "" {
		parsed, err := strconv.ParseInt(rawInst, 10, 64)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid GITHUB_INSTALLATION_ID %q", rawInst)
		}
		instID = parsed
	}

	auth, err := NewAppAuth(AppAuthOptions{
		AppID:          appID,
		PrivateKeyPEM:  keyPEM,
		InstallationID: instID,
	})
	if err != nil {
		t.Fatalf("NewAppAuth failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	botID, err := auth.BotIdentity(ctx)
	if err != nil {
		t.Fatalf("BotIdentity failed: %v", err)
	}
	if botID.Login == "" || botID.GitAuthorEmail == "" {
		t.Fatalf("incomplete BotIdentity: %+v", botID)
	}

	owner, _, ok := strings.Cut(repo, "/")
	if !ok || owner == "" {
		t.Fatalf("invalid GITHUB_TEST_REPO %q", repo)
	}
	tok, err := auth.InstallationToken(ctx, owner)
	if err != nil {
		t.Fatalf("InstallationToken(%q) failed: %v", owner, err)
	}
	if tok == "" {
		t.Fatalf("InstallationToken(%q) returned empty token", owner)
	}

	c := NewClient("", auth, nil)
	// Query with a no-op resolver just to verify GraphQL query shape & auth succeed cleanly.
	_, err = c.ConflictingPRs(ctx, repo, "main", func(string) string { return "" })
	if err != nil {
		t.Fatalf("ConflictingPRs live query failed: %v", err)
	}
}
