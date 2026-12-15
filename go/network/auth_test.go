package network

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/estuary/flow/go/gazette/auth"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	pf "github.com/estuary/flow/go/protocols/flow"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// completeAuthRedirect is dispatched ahead of verifyAuthorization (see
// serveConnHTTP), so any client which can resolve a task hostname reaches it
// with parameters of its choosing. An unpinned `orig_url` would therefore turn
// every task domain into an open redirect, and would hand the auth cookie this
// handler sets to whatever origin the caller named.
func TestCompleteAuthRedirectPinsOrigURLToHost(t *testing.T) {
	for _, tc := range []struct {
		name     string
		origUrl  string
		wantCode string
	}{
		{"same host is allowed", "https://task.example.com/some/path", "307"},
		{"foreign host is rejected", "https://evil.example.com/", "400"},
		{"scheme-relative foreign host is rejected", "//evil.example.com/", "400"},
		{"host-relative path is rejected", "/some/path", "400"},
		{"unparseable URL is rejected", "https://[::1", "400"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req = httptest.NewRequest("GET", "https://task.example.com/auth-redirect", nil)
			var query = req.URL.Query()
			query.Set("token", "a-task-token")
			query.Set("orig_url", tc.origUrl)
			req.URL.RawQuery = query.Encode()

			var rec = httptest.NewRecorder()
			completeAuthRedirect(rec, req)

			var resp = rec.Result()
			if got := resp.Status[:3]; got != tc.wantCode {
				t.Errorf("status = %s, want %s", got, tc.wantCode)
			}

			// A rejected redirect must not leave the caller's token behind as a
			// cookie, since that is half of the attack this check prevents.
			var cookies = resp.Cookies()
			if tc.wantCode == "400" && len(cookies) != 0 {
				t.Errorf("rejected request set %d cookie(s), want none", len(cookies))
			}
			if tc.wantCode != "307" {
				return
			}
			if got := resp.Header.Get("Location"); got != tc.origUrl {
				t.Errorf("Location = %q, want %q", got, tc.origUrl)
			}
			if len(cookies) != 1 || cookies[0].Name != AuthCookieName || cookies[0].Value != "a-task-token" {
				t.Errorf("cookies = %v, want a single %s carrying the token", cookies, AuthCookieName)
			}
		})
	}
}

// The parameters are required, and their absence is reported before any
// redirect or cookie is written.
func TestCompleteAuthRedirectRequiresParameters(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
	}{
		{"missing token", "orig_url=https://task.example.com/"},
		{"missing orig_url", "token=a-task-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req = httptest.NewRequest("GET", "https://task.example.com/auth-redirect?"+tc.query, nil)
			var rec = httptest.NewRecorder()
			completeAuthRedirect(rec, req)

			var resp = rec.Result()
			if resp.StatusCode != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", resp.StatusCode, http.StatusBadRequest)
			}
			if got := len(resp.Cookies()); got != 0 {
				t.Errorf("set %d cookie(s), want none", got)
			}
		})
	}
}

func TestScrubProxyRequest(t *testing.T) {
	var sign = func(key string, capability pb.Capability, ttl time.Duration) string {
		var keyed, err = auth.NewKeyedAuth(key)
		require.NoError(t, err)
		ctx, err := keyed.Authorize(context.Background(), pb.Claims{Capability: capability}, ttl)
		require.NoError(t, err)
		var md, _ = metadata.FromOutgoingContext(ctx)
		return md.Get("authorization")[0]
	}
	const ourKey, otherKey = "c2VjcmV0", "b3RoZXI="

	var keyed, err = auth.NewKeyedAuth(ourKey)
	require.NoError(t, err)

	var (
		proxyToken   = sign(ourKey, pf.Capability_NETWORK_PROXY, time.Hour)
		readToken    = sign(ourKey, pb.Capability_READ, time.Hour)
		foreignToken = sign(otherKey, pf.Capability_NETWORK_PROXY, time.Hour)
	)
	const authCookie = AuthCookieName + "=a-token"
	// More cookies than net/http will parse.
	var manyCookies = strings.Repeat("a=1; ", 5000)

	for _, tc := range []struct {
		name       string
		public     bool
		verifier   pb.Verifier
		auth       []string
		cookie     string
		wantAuth   []string
		wantCookie string
	}{
		{"private drops its credentials", false, keyed, []string{proxyToken}, "a=1; " + authCookie + "; b=2", nil, "a=1; b=2"},
		{"private drops any authorization", false, keyed, []string{"Basic dTpw"}, "", nil, ""},
		{"public drops our token", true, keyed, []string{proxyToken}, "", nil, ""},
		{"public drops our token of another capability", true, keyed, []string{readToken}, "", nil, ""},
		{"public drops our token among others", true, keyed, []string{"Bearer secret", proxyToken}, "", []string{"Bearer secret"}, ""},
		{"public drops our token of a lowercase scheme", true, keyed, []string{"bearer" + strings.TrimPrefix(proxyToken, "Bearer")}, "", nil, ""},
		{"public drops our token after extra spaces", true, keyed, []string{"Bearer  " + strings.TrimPrefix(proxyToken, "Bearer ")}, "", nil, ""},
		{"public keeps another issuer's token", true, keyed, []string{foreignToken}, "", []string{foreignToken}, ""},
		{"public keeps a webhook secret", true, keyed, []string{"Bearer secret"}, "", []string{"Bearer secret"}, ""},
		{"public keeps basic authorization", true, keyed, []string{"Basic dTpw"}, "", []string{"Basic dTpw"}, ""},
		{"public drops the auth cookie", true, keyed, nil, "a=1; " + authCookie + "; b=2", nil, "a=1; b=2"},
		{"public drops a lone auth cookie", true, keyed, nil, authCookie, nil, ""},
		{"public drops the auth cookie of an unparseable header", true, keyed, nil, manyCookies + authCookie, nil, ""},
		{"private drops the auth cookie of an unparseable header", false, keyed, nil, manyCookies + authCookie, nil, ""},
		{"public keeps other cookies as sent", true, keyed, nil, `a="x y";b=2`, nil, `a="x y";b=2`},
		{"public without keys keeps authorization", true, auth.NewNoopAuth(), []string{"Bearer secret"}, authCookie, []string{"Bearer secret"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req = httptest.NewRequest("GET", "https://task.example.com/", nil)
			for _, value := range tc.auth {
				req.Header.Add("Authorization", value)
			}
			if tc.cookie != "" {
				req.Header.Set("Cookie", tc.cookie)
			}
			scrubProxyRequest(req, tc.public, tc.verifier)

			require.Equal(t, tc.wantAuth, req.Header["Authorization"])
			require.Equal(t, tc.wantCookie, req.Header.Get("Cookie"))
		})
	}
}
