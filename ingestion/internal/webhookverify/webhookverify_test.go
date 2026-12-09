package webhookverify

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/plaid/plaid-go/v46/plaid"
)

// Real Plaid webhooks can't be tested here without a public URL (ngrok) and
// a live Sandbox delivery — so this signs a JWT with a throwaway key,
// exactly the shape Plaid's real ones take, and points Verify at a fake
// KeyFetcher instead of a real Plaid API call. This proves the actual
// crypto/parsing logic is correct (not just "garbage input gets rejected",
// which a broken implementation would also do).
func generateSignedWebhook(t *testing.T, body []byte, iat time.Time) (string, KeyFetcher) {
	t.Helper()

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generating test key: %v", err)
	}

	bodyHash := sha256.Sum256(body)

	token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{
		"iat":                 iat.Unix(),
		"request_body_sha256": hex.EncodeToString(bodyHash[:]),
	})
	// A key ID of its own: Verify caches keys by ID for the whole process, so
	// a shared ID would verify this token against another test's key and
	// fail on the signature before reaching the check the test is about.
	token.Header["kid"] = uniqueKeyID()

	signed, err := token.SignedString(priv)
	if err != nil {
		t.Fatalf("signing test token: %v", err)
	}

	// The x/y coordinates Plaid's real /webhook_verification_key/get would
	// return — same base64url, no-padding encoding used throughout the JWK spec.
	fetcher := func(ctx context.Context, keyID string) (plaid.JWKPublicKey, error) {
		return plaid.JWKPublicKey{
			Kty: "EC",
			Crv: "P-256",
			Kid: keyID,
			X:   base64.RawURLEncoding.EncodeToString(priv.PublicKey.X.Bytes()),
			Y:   base64.RawURLEncoding.EncodeToString(priv.PublicKey.Y.Bytes()),
		}, nil
	}

	return signed, fetcher
}

func uniqueKeyID() string {
	b := make([]byte, 6)
	rand.Read(b)
	return "test-key-" + hex.EncodeToString(b)
}

// When the cache is cold, a burst of webhooks with the same key ID must make
// one lookup between them, not one each: the webhook drill's 60 genuine
// webhooks after a restart used up the lookup limit and got 503s.
func TestVerify_ConcurrentLookupsOfOneKeyIDShareOneFetch(t *testing.T) {
	body := []byte(`{"item_id":"real-item"}`)
	token, fetch := generateSignedWebhook(t, body, time.Now())
	var calls atomic.Int32
	slowFetch := func(ctx context.Context, keyID string) (plaid.JWKPublicKey, error) {
		calls.Add(1)
		time.Sleep(50 * time.Millisecond)
		return fetch(ctx, keyID)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 30)
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- Verify(context.Background(), slowFetch, token, body)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("a concurrent verify failed: %v", err)
		}
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("want 1 key lookup, got %d", n)
	}
}

// A failed lookup isn't cached: the next webhook tries again.
func TestVerify_AFailedLookupIsTriedAgain(t *testing.T) {
	body := []byte(`{"item_id":"real-item"}`)
	token, fetch := generateSignedWebhook(t, body, time.Now())
	down := true
	flaky := func(ctx context.Context, keyID string) (plaid.JWKPublicKey, error) {
		if down {
			return plaid.JWKPublicKey{}, errors.New("plaid is down")
		}
		return fetch(ctx, keyID)
	}
	if err := Verify(context.Background(), flaky, token, body); err == nil {
		t.Fatal("expected the outage to fail verification")
	}
	down = false
	if err := Verify(context.Background(), flaky, token, body); err != nil {
		t.Fatalf("expected the retry to succeed, got %v", err)
	}
}

func TestVerify_AcceptsGenuineWebhook(t *testing.T) {
	body := []byte(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":"real-item"}`)
	token, fetcher := generateSignedWebhook(t, body, time.Now())

	if err := Verify(context.Background(), fetcher, token, body); err != nil {
		t.Errorf("expected a correctly signed, untampered webhook to be accepted, got error: %v", err)
	}
}

func TestVerify_RejectsTamperedBody(t *testing.T) {
	originalBody := []byte(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":"real-item"}`)
	token, fetcher := generateSignedWebhook(t, originalBody, time.Now())

	// The signature is valid, but the body arriving at Verify doesn't match
	// what was actually signed — simulating a body altered in transit.
	tamperedBody := []byte(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":"attacker-item"}`)

	err := Verify(context.Background(), fetcher, token, tamperedBody)
	if err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Errorf("expected a tampered body to be rejected for its hash, got %v", err)
	}
}

func TestVerify_RejectsExpiredToken(t *testing.T) {
	body := []byte(`{"webhook_type":"TRANSACTIONS","webhook_code":"SYNC_UPDATES_AVAILABLE","item_id":"real-item"}`)
	token, fetcher := generateSignedWebhook(t, body, time.Now().Add(-10*time.Minute))

	err := Verify(context.Background(), fetcher, token, body)
	if err == nil || !strings.Contains(err.Error(), "too old") {
		t.Errorf("expected a webhook signed 10 minutes ago to be rejected as too old, got %v", err)
	}
}

func TestVerify_RejectsMissingHeader(t *testing.T) {
	if err := Verify(context.Background(), nil, "", []byte("{}")); err == nil {
		t.Error("expected a missing Plaid-Verification header to be rejected, but Verify returned nil")
	}
}

func TestVerify_RejectsMalformedJWT(t *testing.T) {
	if err := Verify(context.Background(), nil, "not.a.real.jwt", []byte("{}")); err == nil {
		t.Error("expected a malformed JWT to be rejected, but Verify returned nil")
	}
}
