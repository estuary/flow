package runtime

import (
	"encoding/json"
	"net/http"

	pb "github.com/estuary/flow/go/gazette/broker/protocol"
	"github.com/estuary/flow/go/overlay"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// OverlayDecryptPath is the reactor front-door HTTP endpoint which decrypts
// the encrypted overlay of a task log entry.
const OverlayDecryptPath = "/v1/overlay/decrypt"

// Ceiling on a decrypt request body.
const maxOverlayRequestBytes = 1 << 20 // 1MB.

// overlayHTTP decrypts overlays for callers who may read the log journal
// that the overlay was written to. Any reactor of the data plane can serve
// any overlay, because all of them hold the data plane's auth keys.
//
//	POST /v1/overlay/decrypt
//	Authorization: Bearer <token>    -- the `/authorize/user/task` broker
//	                                    token which read the log journal.
//	Content-Type: application/json
//
//	{"overlay": "<sealed overlay>"}
//
// The response is the decrypted value, which the caller merges into the entry
// as specified by `merge` of the Rust `overlay` crate:
//
//	{"overlay": {...}}
//
// An error is `{"error": {"grpcCode": ..., "httpCode": ..., "message": ...,
// "httpStatus": ...}}` with a matching HTTP status. An overlay which can't be
// opened, and one of a journal that the token doesn't cover, are both a 404:
// the two are deliberately not distinguished.
type overlayHTTP struct {
	opener   *overlay.Opener
	verifier pb.Verifier
}

func (h *overlayHTTP) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")

	if req.Method != http.MethodPost {
		writeStreamError(w, false, status.Error(codes.InvalidArgument, "expected POST"))
		return
	}
	// Authenticate before reading the body, as anyone can reach this endpoint.
	// The Verifier reads the token from incoming gRPC metadata.
	var ctx = metadata.NewIncomingContext(req.Context(),
		metadata.Pairs("authorization", req.Header.Get("Authorization")))
	var _, cancel, claims, err = h.verifier.Verify(ctx, pb.Capability_READ)
	if err != nil {
		writeStreamError(w, false, err)
		return
	}
	defer cancel()

	var body struct {
		Overlay string `json:"overlay"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, req.Body, maxOverlayRequestBytes)).Decode(&body); err != nil {
		writeStreamError(w, false, status.Errorf(codes.InvalidArgument, "parsing request body: %s", err))
		return
	}

	contents, err := h.opener.Open(body.Overlay)
	if err != nil || !claims.Selector.Matches(
		pb.LabelSet{Labels: []pb.Label{{Name: "name", Value: contents.Journal}}}) {
		writeStreamError(w, false, status.Error(codes.NotFound,
			"overlay cannot be decrypted, or its journal is not covered by this token"))
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]json.RawMessage{"overlay": contents.Overlay})
}
