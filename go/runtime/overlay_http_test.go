package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/estuary/flow/go/gazette/auth"
	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/overlay"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

func TestOverlayDecrypt(t *testing.T) {
	var vector struct {
		AuthKey  string
		Contents overlay.Contents
		Sealed   string
	}
	var b, err = os.ReadFile("../../crates/overlay/testdata/sealed.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &vector))

	keyed, err := auth.NewKeyedAuth(vector.AuthKey)
	require.NoError(t, err)
	opener, err := overlay.NewOpener(vector.AuthKey)
	require.NoError(t, err)
	var handler = &overlayHTTP{opener: opener, verifier: keyed}

	var mint = func(capability pb.Capability, name, value string) string {
		var ctx, err = keyed.Authorize(context.Background(), pb.Claims{
			Capability: capability,
			Selector:   pb.LabelSelector{Include: pb.MustLabelSet(name, value)},
		}, time.Hour)
		require.NoError(t, err)
		var md, _ = metadata.FromOutgoingContext(ctx)
		return md.Get("authorization")[0]
	}
	sealedBody, err := json.Marshal(map[string]string{"overlay": vector.Sealed})
	require.NoError(t, err)

	var journal = vector.Contents.Journal
	var reader = mint(pb.Capability_READ, "name", journal)
	const uncovered = `{"error":{"grpcCode":5,"httpCode":404,"httpStatus":"Not Found","message":"overlay cannot be decrypted, or its journal is not covered by this token"}}`

	for _, tc := range []struct {
		name, method, token, body string
		status                    int
		expect                    string
	}{
		{"reads the journal", http.MethodPost, reader, string(sealedBody),
			200, `{"overlay":` + string(vector.Contents.Overlay) + `}`},
		{"reads a prefix of the journal", http.MethodPost, mint(pb.Capability_READ, "name:prefix", "ops/tasks/"), string(sealedBody),
			200, `{"overlay":` + string(vector.Contents.Overlay) + `}`},
		{"reads another journal", http.MethodPost, mint(pb.Capability_READ, "name", journal+"1"), string(sealedBody), 404, uncovered},
		{"is a token of shards", http.MethodPost, mint(pb.Capability_READ, "id:prefix", "capture/acmeCo/"), string(sealedBody), 404, uncovered},
		{"is not an overlay", http.MethodPost, reader, `{"overlay":"AAAA"}`, 404, uncovered},
		{"cannot read", http.MethodPost, mint(pb.Capability_LIST, "name", journal), string(sealedBody), 401, ""},
		{"has no token", http.MethodPost, "", string(sealedBody), 401, ""},
		{"has a malformed body", http.MethodPost, reader, `{`, 400, ""},
		{"is not a POST", http.MethodGet, reader, "", 400, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req = httptest.NewRequest(tc.method, OverlayDecryptPath, strings.NewReader(tc.body))
			if tc.token != "" {
				req.Header.Set("Authorization", tc.token)
			}
			var w = httptest.NewRecorder()
			handler.ServeHTTP(w, req)

			var body, err = io.ReadAll(w.Body)
			require.NoError(t, err)
			require.Equal(t, tc.status, w.Code, string(body))
			require.Equal(t, "application/json", w.Header().Get("Content-Type"))
			if tc.expect != "" {
				require.JSONEq(t, tc.expect, string(body))
			} else {
				require.Contains(t, string(body), `"error"`)
			}
		})
	}
}
