package overlay

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpen(t *testing.T) {
	var vector struct {
		AuthKey  string
		Contents Contents
		Sealed   string
	}
	var b, err = os.ReadFile("../../crates/overlay/testdata/sealed.json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &vector))

	var other = base64.StdEncoding.EncodeToString([]byte("other"))
	opener, err := NewOpener("AA== " + other + ", " + vector.AuthKey)
	require.NoError(t, err)

	// Any key of the Opener may open an overlay.
	contents, err := opener.Open(vector.Sealed)
	require.NoError(t, err)
	require.Equal(t, vector.Contents, contents)

	var flip = func(index int) string {
		var raw, err = base64.StdEncoding.DecodeString(vector.Sealed)
		require.NoError(t, err)
		raw[index] ^= 0x80
		return base64.StdEncoding.EncodeToString(raw)
	}
	for _, tc := range []struct{ name, sealed, expect string }{
		{"version", flip(0), "overlay has unknown version 129"},
		{"nonce", flip(1), "no key decrypts this overlay"},
		{"ciphertext", flip(20), "no key decrypts this overlay"},
		{"truncated", vector.Sealed[:8], "overlay is truncated"},
		{"empty", "", "overlay is empty"},
		{"encoding", "not base64!", "overlay is not base64: illegal base64 data at input byte 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var _, err = opener.Open(tc.sealed)
			require.EqualError(t, err, tc.expect)
		})
	}

	opener, err = NewOpener(other)
	require.NoError(t, err)
	_, err = opener.Open(vector.Sealed)
	require.EqualError(t, err, "no key decrypts this overlay")

	_, err = NewOpener("!")
	require.ErrorContains(t, err, "failed to decode key at index 0")
}
