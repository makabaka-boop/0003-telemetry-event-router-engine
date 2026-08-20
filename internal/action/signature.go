package action

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"hash"
)

// Signer computes and verifies an HMAC-SHA256 signature over a payload so a
// forward target can authenticate that the payload originated from this engine.
type Signer struct {
	Secret  []byte
	newHash func() hash.Hash
}

// NewSigner builds a signer from a shared secret. An empty secret yields a
// signer that produces a zero-length signature (effectively unsigned).
func NewSigner(secret string) *Signer {
	return &Signer{Secret: []byte(secret), newHash: sha256.New}
}

// Sign returns the hex-encoded HMAC-SHA256 signature of payload.
func (s *Signer) Sign(payload []byte) string {
	mac := hmac.New(s.newHash, s.Secret)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// Verify reports whether sig matches the computed signature of payload.
func (s *Signer) Verify(payload []byte, sig string) bool {
	return hmac.Equal([]byte(s.Sign(payload)), []byte(sig))
}
