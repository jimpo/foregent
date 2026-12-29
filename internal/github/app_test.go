package github

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func generateTestRSAKeys(t *testing.T) (*rsa.PrivateKey, string, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate rsa key: %v", err)
	}
	pkcs1PEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))
	pkcs8DER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8 key: %v", err)
	}
	pkcs8PEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "PRIVATE KEY",
		Bytes: pkcs8DER,
	}))
	return key, pkcs1PEM, pkcs8PEM
}

func TestParsePrivateKeyPEM(t *testing.T) {
	wantKey, pkcs1PEM, pkcs8PEM := generateTestRSAKeys(t)

	t.Run("PKCS1", func(t *testing.T) {
		got, err := ParsePrivateKeyPEM(pkcs1PEM)
		if err != nil {
			t.Fatalf("ParsePrivateKeyPEM PKCS#1 failed: %v", err)
		}
		if !got.Equal(wantKey) {
			t.Fatalf("parsed PKCS#1 key does not match original")
		}
	})

	t.Run("PKCS8", func(t *testing.T) {
		got, err := ParsePrivateKeyPEM(pkcs8PEM)
		if err != nil {
			t.Fatalf("ParsePrivateKeyPEM PKCS#8 failed: %v", err)
		}
		if !got.Equal(wantKey) {
			t.Fatalf("parsed PKCS#8 key does not match original")
		}
	})

	t.Run("LiteralNewlineEscapes", func(t *testing.T) {
		escaped := "  " + strings.ReplaceAll(pkcs8PEM, "\n", `\n`) + "  "
		got, err := ParsePrivateKeyPEM(escaped)
		if err != nil {
			t.Fatalf("ParsePrivateKeyPEM escaped failed: %v", err)
		}
		if !got.Equal(wantKey) {
			t.Fatalf("parsed escaped key does not match original")
		}
	})

	t.Run("InvalidPEM", func(t *testing.T) {
		secretGarbage := "not-a-valid-pem-secret-payload"
		_, err := ParsePrivateKeyPEM(secretGarbage)
		if err == nil {
			t.Fatal("expected error for invalid PEM")
		}
		if strings.Contains(err.Error(), secretGarbage) {
			t.Fatalf("error leaked input PEM contents: %v", err)
		}
	})

	t.Run("NonRSAPKCS8", func(t *testing.T) {
		ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate ecdsa key: %v", err)
		}
		der, err := x509.MarshalPKCS8PrivateKey(ecKey)
		if err != nil {
			t.Fatalf("marshal ecdsa pkcs8: %v", err)
		}
		ecPEM := string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}))
		_, err = ParsePrivateKeyPEM(ecPEM)
		if err == nil {
			t.Fatal("expected error for non-RSA PKCS#8 key")
		}
		if strings.Contains(err.Error(), "BEGIN PRIVATE KEY") {
			t.Fatalf("error leaked PEM header: %v", err)
		}
	})
}

func TestNewAppAuthValidation(t *testing.T) {
	_, pkcs1PEM, _ := generateTestRSAKeys(t)

	cases := []struct {
		name string
		opts AppAuthOptions
	}{
		{
			name: "missing AppID",
			opts: AppAuthOptions{PrivateKeyPEM: pkcs1PEM},
		},
		{
			name: "non-numeric AppID",
			opts: AppAuthOptions{AppID: "abc", PrivateKeyPEM: pkcs1PEM},
		},
		{
			name: "zero AppID",
			opts: AppAuthOptions{AppID: "0", PrivateKeyPEM: pkcs1PEM},
		},
		{
			name: "negative AppID",
			opts: AppAuthOptions{AppID: "-5", PrivateKeyPEM: pkcs1PEM},
		},
		{
			name: "negative InstallationID",
			opts: AppAuthOptions{AppID: "123", PrivateKeyPEM: pkcs1PEM, InstallationID: -1},
		},
		{
			name: "bad PrivateKeyPEM",
			opts: AppAuthOptions{AppID: "123", PrivateKeyPEM: "bad-key"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewAppAuth(tc.opts); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestAppAuthMintJWT(t *testing.T) {
	privKey, pkcs1PEM, _ := generateTestRSAKeys(t)
	auth, err := NewAppAuth(AppAuthOptions{
		AppID:         "424242",
		PrivateKeyPEM: pkcs1PEM,
	})
	if err != nil {
		t.Fatalf("NewAppAuth: %v", err)
	}

	fixedNow := time.Date(2026, 12, 29, 13, 0, 0, 0, time.UTC)
	auth.now = func() time.Time { return fixedNow }

	tok, err := auth.mintJWT()
	if err != nil {
		t.Fatalf("mintJWT: %v", err)
	}

	parts := strings.Split(tok, ".")
	if len(parts) != 3 {
		t.Fatalf("expected 3 JWT segments, got %d", len(parts))
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		t.Fatalf("decode header: %v", err)
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		t.Fatalf("unmarshal header: %v", err)
	}
	if header.Alg != "RS256" || header.Typ != "JWT" {
		t.Fatalf("unexpected header: %+v", header)
	}

	claimsBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Fatalf("decode claims: %v", err)
	}
	var claims struct {
		Iat int64  `json:"iat"`
		Exp int64  `json:"exp"`
		Iss string `json:"iss"`
	}
	if err := json.Unmarshal(claimsBytes, &claims); err != nil {
		t.Fatalf("unmarshal claims: %v", err)
	}
	if claims.Iss != "424242" {
		t.Fatalf("iss = %q, want 424242", claims.Iss)
	}
	if claims.Iat != fixedNow.Unix()-60 {
		t.Fatalf("iat = %d, want %d", claims.Iat, fixedNow.Unix()-60)
	}
	if claims.Exp != fixedNow.Unix()+int64((9*time.Minute).Seconds()) {
		t.Fatalf("exp = %d, want %d", claims.Exp, fixedNow.Unix()+540)
	}
	if claims.Exp-claims.Iat != 600 {
		t.Fatalf("exp - iat = %d, want 600", claims.Exp-claims.Iat)
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("decode signature: %v", err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(&privKey.PublicKey, crypto.SHA256, digest[:], sig); err != nil {
		t.Fatalf("JWT signature verification failed: %v", err)
	}
}

func TestAppAuthBotIdentityAndGitIdentity(t *testing.T) {
	_, pkcs1PEM, _ := generateTestRSAKeys(t)

	var appHits atomic.Int32
	var userHits atomic.Int32
	var instHits atomic.Int32
	var tokenHits atomic.Int32
	var userAuthHeader atomic.Value

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/app":
			appHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"slug":"foregent"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/app/installations":
			instHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":202,"account":{"login":"org-b"}},{"id":101,"account":{"login":"org-a"}}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/101/access_tokens":
			tokenHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			exp := time.Now().UTC().Add(60 * time.Minute).Format(time.RFC3339)
			_, _ = fmt.Fprintf(w, `{"token":"ghs_inst_101","expires_at":%q}`, exp)
		case r.Method == http.MethodGet && r.URL.Path == "/users/foregent[bot]":
			userHits.Add(1)
			userAuthHeader.Store(r.Header.Get("Authorization"))
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":987654,"login":"foregent[bot]"}`))
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.String())
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	auth, err := NewAppAuth(AppAuthOptions{
		APIURL:        srv.URL,
		AppID:         "1234",
		PrivateKeyPEM: pkcs1PEM,
	})
	if err != nil {
		t.Fatalf("NewAppAuth: %v", err)
	}

	ctx := context.Background()
	id, err := auth.BotIdentity(ctx)
	if err != nil {
		t.Fatalf("BotIdentity: %v", err)
	}
	if id.Login != "foregent[bot]" || id.UserID != 987654 || id.GitAuthorName != "foregent[bot]" {
		t.Fatalf("unexpected BotIdentity: %+v", id)
	}
	wantEmail := "987654+foregent[bot]@users.noreply.github.com"
	if id.GitAuthorEmail != wantEmail {
		t.Fatalf("GitAuthorEmail = %q, want %q", id.GitAuthorEmail, wantEmail)
	}
	if gotAuth, _ := userAuthHeader.Load().(string); gotAuth != "Bearer ghs_inst_101" {
		t.Fatalf("GET /users/... Authorization = %q, want Bearer ghs_inst_101", gotAuth)
	}

	name, email, err := auth.GitIdentity(ctx)
	if err != nil {
		t.Fatalf("GitIdentity: %v", err)
	}
	if name != "foregent[bot]" || email != wantEmail {
		t.Fatalf("GitIdentity = (%q, %q), want (%q, %q)", name, email, "foregent[bot]", wantEmail)
	}

	// Subsequent calls must use cached identity without extra HTTP hits.
	if _, err := auth.BotIdentity(ctx); err != nil {
		t.Fatalf("cached BotIdentity: %v", err)
	}
	if appHits.Load() != 1 || userHits.Load() != 1 || instHits.Load() != 1 || tokenHits.Load() != 1 {
		t.Fatalf("unexpected hit counts: app=%d user=%d inst=%d token=%d",
			appHits.Load(), userHits.Load(), instHits.Load(), tokenHits.Load())
	}
}

func TestAppAuthInstallationDiscoveryAndOverride(t *testing.T) {
	_, pkcs1PEM, _ := generateTestRSAKeys(t)

	t.Run("PerOwnerDiscoveryAndRefreshForNewOwner", func(t *testing.T) {
		var mu sync.Mutex
		var listCalls int
		tokenCalls := make(map[string]int)
		includeBeta := false

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			w.Header().Set("Content-Type", "application/json")

			switch {
			case r.Method == http.MethodGet && r.URL.Path == "/app/installations":
				listCalls++
				if includeBeta {
					_, _ = w.Write([]byte(`[{"id":11,"account":{"login":"AlphaOrg"}},{"id":22,"account":{"login":"BetaOrg"}}]`))
				} else {
					_, _ = w.Write([]byte(`[{"id":11,"account":{"login":"AlphaOrg"}}]`))
				}
			case r.Method == http.MethodPost && r.URL.Path == "/app/installations/11/access_tokens":
				tokenCalls["11"]++
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"token":"tok_alpha_%d","expires_at":%q}`, tokenCalls["11"], time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
			case r.Method == http.MethodPost && r.URL.Path == "/app/installations/22/access_tokens":
				tokenCalls["22"]++
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"token":"tok_beta_%d","expires_at":%q}`, tokenCalls["22"], time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		auth, err := NewAppAuth(AppAuthOptions{
			APIURL:        srv.URL,
			AppID:         "77",
			PrivateKeyPEM: pkcs1PEM,
		})
		if err != nil {
			t.Fatalf("NewAppAuth: %v", err)
		}

		ctx := context.Background()
		tok, err := auth.InstallationToken(ctx, "alphaorg")
		if err != nil || tok != "tok_alpha_1" {
			t.Fatalf("first alphaorg token = (%q, %v), want tok_alpha_1", tok, err)
		}
		tok, err = auth.InstallationToken(ctx, "ALPHAORG")
		if err != nil || tok != "tok_alpha_1" {
			t.Fatalf("cached ALPHAORG token = (%q, %v), want tok_alpha_1", tok, err)
		}

		// Unknown owner triggers one installations refresh and still fails clearly.
		if _, err := auth.InstallationToken(ctx, "missing-org"); err == nil || !strings.Contains(err.Error(), "missing-org") {
			t.Fatalf("expected clear unknown-owner error, got: %v", err)
		}

		// Newly installed owner triggers one installations refresh and succeeds.
		mu.Lock()
		includeBeta = true
		mu.Unlock()
		tok, err = auth.InstallationToken(ctx, "betaorg")
		if err != nil || tok != "tok_beta_1" {
			t.Fatalf("betaorg token = (%q, %v), want tok_beta_1", tok, err)
		}

		mu.Lock()
		defer mu.Unlock()
		if listCalls != 3 {
			t.Fatalf("listCalls = %d, want 3 (alphaorg, missing-org, betaorg)", listCalls)
		}
		if tokenCalls["11"] != 1 || tokenCalls["22"] != 1 {
			t.Fatalf("unexpected tokenCalls: %+v", tokenCalls)
		}
	})

	t.Run("ExplicitInstallationIDSkipsDiscovery", func(t *testing.T) {
		var listCalls atomic.Int32
		var tokenCalls atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/app/installations" {
				listCalls.Add(1)
				http.Error(w, "should not list installations", http.StatusInternalServerError)
				return
			}
			if r.Method == http.MethodPost && r.URL.Path == "/app/installations/999/access_tokens" {
				tokenCalls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"token":"tok_override","expires_at":%q}`, time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		auth, err := NewAppAuth(AppAuthOptions{
			APIURL:         srv.URL,
			AppID:          "77",
			PrivateKeyPEM:  pkcs1PEM,
			InstallationID: 999,
		})
		if err != nil {
			t.Fatalf("NewAppAuth: %v", err)
		}

		tok, err := auth.InstallationToken(context.Background(), "any-owner")
		if err != nil || tok != "tok_override" {
			t.Fatalf("InstallationToken = (%q, %v), want tok_override", tok, err)
		}
		if listCalls.Load() != 0 || tokenCalls.Load() != 1 {
			t.Fatalf("listCalls=%d tokenCalls=%d, want 0 and 1", listCalls.Load(), tokenCalls.Load())
		}
	})
}

func TestAppAuthProactiveRefreshAndShortTTL(t *testing.T) {
	_, pkcs1PEM, _ := generateTestRSAKeys(t)

	t.Run("ProactiveRefreshAt45m", func(t *testing.T) {
		now := time.Date(2026, 12, 29, 13, 0, 0, 0, time.UTC)
		var tokenSeq atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/app/installations/50/access_tokens" {
				http.NotFound(w, r)
				return
			}
			n := tokenSeq.Add(1)
			exp := now.Add(60 * time.Minute).Format(time.RFC3339)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"token":"tok_%d","expires_at":%q}`, n, exp)
		}))
		defer srv.Close()

		auth, err := NewAppAuth(AppAuthOptions{
			APIURL:         srv.URL,
			AppID:          "88",
			PrivateKeyPEM:  pkcs1PEM,
			InstallationID: 50,
		})
		if err != nil {
			t.Fatalf("NewAppAuth: %v", err)
		}
		auth.now = func() time.Time { return now }

		ctx := context.Background()
		tok, err := auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "tok_1" {
			t.Fatalf("initial token = (%q, %v), want tok_1", tok, err)
		}

		// At t+14m, 46m remains (> 45m margin): must reuse cached token.
		now = now.Add(14 * time.Minute)
		tok, err = auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "tok_1" {
			t.Fatalf("t+14m token = (%q, %v), want cached tok_1", tok, err)
		}

		// At t+16m, 44m remains (< 45m margin): must proactively refresh.
		now = now.Add(2 * time.Minute)
		tok, err = auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "tok_2" {
			t.Fatalf("t+16m token = (%q, %v), want refreshed tok_2", tok, err)
		}
		if tokenSeq.Load() != 2 {
			t.Fatalf("tokenSeq = %d, want 2", tokenSeq.Load())
		}
	})

	t.Run("ShortTTLTokenDoesNotThrash", func(t *testing.T) {
		now := time.Date(2026, 12, 29, 14, 0, 0, 0, time.UTC)
		var tokenSeq atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/app/installations/51/access_tokens" {
				http.NotFound(w, r)
				return
			}
			n := tokenSeq.Add(1)
			exp := now.Add(10 * time.Second).Format(time.RFC3339)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"token":"short_%d","expires_at":%q}`, n, exp)
		}))
		defer srv.Close()

		auth, err := NewAppAuth(AppAuthOptions{
			APIURL:         srv.URL,
			AppID:          "88",
			PrivateKeyPEM:  pkcs1PEM,
			InstallationID: 51,
		})
		if err != nil {
			t.Fatalf("NewAppAuth: %v", err)
		}
		auth.now = func() time.Time { return now }

		ctx := context.Background()
		tok, err := auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "short_1" {
			t.Fatalf("initial short token = (%q, %v), want short_1", tok, err)
		}

		// At t+5s (5s left > 2.5s scaled margin): must reuse cached token without thrashing.
		now = now.Add(5 * time.Second)
		tok, err = auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "short_1" {
			t.Fatalf("t+5s short token = (%q, %v), want cached short_1", tok, err)
		}
		if tokenSeq.Load() != 1 {
			t.Fatalf("tokenSeq = %d, want 1", tokenSeq.Load())
		}

		// At t+8s (2s left <= 2.5s scaled margin): refreshes.
		now = now.Add(3 * time.Second)
		tok, err = auth.InstallationToken(ctx, "acme")
		if err != nil || tok != "short_2" {
			t.Fatalf("t+8s short token = (%q, %v), want short_2", tok, err)
		}
	})
}

func TestAppAuthRefreshAfter401(t *testing.T) {
	_, pkcs1PEM, _ := generateTestRSAKeys(t)

	var tokenSeq atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/app/installations/60/access_tokens" {
			http.NotFound(w, r)
			return
		}
		n := tokenSeq.Add(1)
		exp := time.Now().UTC().Add(60 * time.Minute).Format(time.RFC3339)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"token":"tok_401_%d","expires_at":%q}`, n, exp)
	}))
	defer srv.Close()

	auth, err := NewAppAuth(AppAuthOptions{
		APIURL:         srv.URL,
		AppID:          "99",
		PrivateKeyPEM:  pkcs1PEM,
		InstallationID: 60,
	})
	if err != nil {
		t.Fatalf("NewAppAuth: %v", err)
	}

	ctx := context.Background()
	tok1, err := auth.InstallationToken(ctx, "acme")
	if err != nil || tok1 != "tok_401_1" {
		t.Fatalf("initial token = (%q, %v), want tok_401_1", tok1, err)
	}

	tok2, err := auth.RefreshAfter401(ctx, "acme", tok1)
	if err != nil || tok2 != "tok_401_2" {
		t.Fatalf("RefreshAfter401 = (%q, %v), want tok_401_2", tok2, err)
	}

	// Passing the already-replaced tok1 must coalesce and return cached tok2.
	tokCoalesced, err := auth.RefreshAfter401(ctx, "acme", tok1)
	if err != nil || tokCoalesced != "tok_401_2" {
		t.Fatalf("coalesced RefreshAfter401 = (%q, %v), want tok_401_2", tokCoalesced, err)
	}
	if tokenSeq.Load() != 2 {
		t.Fatalf("tokenSeq = %d, want 2", tokenSeq.Load())
	}
}
