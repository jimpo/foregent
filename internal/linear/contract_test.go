//go:build contract

package linear

import (
	"context"
	"os"
	"testing"
	"time"
)

// Opt-in live Linear OAuth client_credentials & GraphQL contract test.
// Run:
//
//	LINEAR_CLIENT_ID=... LINEAR_CLIENT_SECRET=... [LINEAR_TEST_ISSUE=JIM-1] \
//	  go test -tags=contract -v ./internal/linear
func TestLinearContract_ClientCredentialsAndGraphQL(t *testing.T) {
	cid := os.Getenv("LINEAR_CLIENT_ID")
	csec := os.Getenv("LINEAR_CLIENT_SECRET")
	if cid == "" || csec == "" {
		t.Skip("set LINEAR_CLIENT_ID and LINEAR_CLIENT_SECRET to run live Linear contract test")
	}

	tp := NewTokenProvider("", cid, csec, nil)
	c := NewClient("", tp, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	viewerID, err := c.ViewerID(ctx)
	if err != nil {
		t.Fatalf("ViewerID failed: %v", err)
	}
	if viewerID == "" {
		t.Fatal("ViewerID returned empty string")
	}
	t.Logf("Linear app viewer.id = %s", viewerID)

	// Optional: pass LINEAR_TEST_ISSUE (e.g. a private-team Issue key) to verify
	// client_credentials access and FetchIssue GraphQL schema.
	if issueKey := os.Getenv("LINEAR_TEST_ISSUE"); issueKey != "" {
		iss, err := c.FetchIssue(ctx, issueKey)
		if err != nil {
			t.Fatalf("FetchIssue(%q) failed: %v", issueKey, err)
		}
		if iss.Identifier == "" {
			t.Fatalf("FetchIssue(%q) returned empty identifier", issueKey)
		}
		t.Logf("Fetched %s (%s, state=%s/%s)", iss.Identifier, iss.Title, iss.State.Name, iss.State.Type)
	}
}
