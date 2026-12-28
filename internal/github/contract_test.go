//go:build contract

package github

import (
	"context"
	"os"
	"testing"
	"time"
)

// Opt-in live GitHub GraphQL schema smoke test.
// Run: GITHUB_TOKEN=... GITHUB_TEST_REPO=owner/name go test -tags=contract -v ./internal/github
func TestGitHubContract_MergeabilityGraphQL(t *testing.T) {
	tok := os.Getenv("GITHUB_TOKEN")
	repo := os.Getenv("GITHUB_TEST_REPO")
	if tok == "" || repo == "" {
		t.Skip("set GITHUB_TOKEN and GITHUB_TEST_REPO to run live GitHub contract test")
	}
	c := NewClient("", tok, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Query with a no-op resolver just to verify GraphQL query shape & auth succeed cleanly.
	_, err := c.ConflictingPRs(ctx, repo, "main", func(string) string { return "" })
	if err != nil {
		t.Fatalf("ConflictingPRs live query failed: %v", err)
	}
}
