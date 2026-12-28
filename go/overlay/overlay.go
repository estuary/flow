// Package overlay opens the encrypted overlays of task log entries.
// The Rust `overlay` crate seals them, and documents their format.
package overlay

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const (
	version = 1
	keyInfo = "estuary.dev/encrypted-overlay/v1"
)

// Contents are what a sealed overlay encrypts.
type Contents struct {
	// Journal is the name of the log journal which holds the entry.
	Journal string `json:"journal"`
	// Overlay is the value to merge into the entry's plaintext.
	Overlay json.RawMessage `json:"overlay"`
}

// Opener opens overlays which were sealed under any of its keys.
type Opener struct {
	keys []cipher.AEAD
}

// NewOpener builds an Opener from the auth keys of a data plane. As with
// auth.NewKeyedAuth, they're base64 and separated by whitespace or commas,
// and "AA==" is a placeholder rather than a key.
func NewOpener(base64Keys string) (*Opener, error) {
	var opener = new(Opener)

	for i, encoded := range strings.Fields(strings.ReplaceAll(base64Keys, ",", " ")) {
		if encoded == "AA==" {
			continue
		}
		var authKey, err = base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return nil, fmt.Errorf("failed to decode key at index %d: %w", i, err)
		}
		derived, err := hkdf.Key(sha256.New, authKey, nil, keyInfo, 32)
		if err != nil {
			return nil, fmt.Errorf("deriving overlay key at index %d: %w", i, err)
		}
		block, err := aes.NewCipher(derived)
		if err != nil {
			return nil, fmt.Errorf("building overlay cipher at index %d: %w", i, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("building overlay cipher at index %d: %w", i, err)
		}
		opener.keys = append(opener.keys, aead)
	}
	return opener, nil
}

// Open a sealed overlay. The caller must check that its own caller
// may read the returned Contents.Journal.
func (o *Opener) Open(sealed string) (Contents, error) {
	var raw, err = base64.StdEncoding.DecodeString(sealed)
	if err != nil {
		return Contents{}, fmt.Errorf("overlay is not base64: %w", err)
	} else if len(raw) == 0 {
		return Contents{}, errors.New("overlay is empty")
	} else if raw[0] != version {
		return Contents{}, fmt.Errorf("overlay has unknown version %d", raw[0])
	}

	for _, aead := range o.keys {
		if len(raw) < 1+aead.NonceSize() {
			return Contents{}, errors.New("overlay is truncated")
		}
		var nonce, ciphertext = raw[1 : 1+aead.NonceSize()], raw[1+aead.NonceSize():]

		var plaintext, err = aead.Open(nil, nonce, ciphertext, raw[:1])
		if err != nil {
			continue // Try the next key.
		}
		var contents Contents
		if err = json.Unmarshal(plaintext, &contents); err != nil {
			return Contents{}, fmt.Errorf("decoding overlay contents: %w", err)
		}
		return contents, nil
	}
	return Contents{}, errors.New("no key decrypts this overlay")
}
