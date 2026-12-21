package mojura

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

var _ Encoder = &EncryptedJSONEncoder{}

// NewEncryptedJSONEncoder constructs an AES-GCM encoder for JSON entry payloads.
// key must contain exactly 16, 24, or 32 raw bytes; it is not decoded or derived.
// On error, the returned encoder must not be used.
func NewEncryptedJSONEncoder(key string) (out *EncryptedJSONEncoder, err error) {
	var enc EncryptedJSONEncoder
	switch len(key) {
	case 16, 24, 32:
		enc.key = []byte(key)
	default:
		return nil, fmt.Errorf("invalid AES key length, %d is not accepted: must be 16, 24, or 32 bytes", len(key))
	}

	if enc.aead, err = enc.getAEAD(); err != nil {
		return nil, err
	}

	return &enc, nil
}

// EncryptedJSONEncoder encrypts JSON entry payloads using AES-GCM.
// It does not encrypt relationship keys, entry IDs, or database/history metadata.
type EncryptedJSONEncoder struct {
	// key is the encryption and decryption key
	// Must be 16, 24, or 32 bytes long for AES-128/192/256
	key  []byte
	aead cipher.AEAD
}

// Marshal encodes value as JSON and prepends a random nonce to AES-GCM ciphertext.
func (e *EncryptedJSONEncoder) Marshal(value any) (bs []byte, err error) {
	var marshalled []byte
	if marshalled, err = json.Marshal(value); err != nil {
		return nil, err
	}

	return e.encrypt(marshalled)
}

// Unmarshal decrypts bs and decodes JSON into val. If decryption fails, it accepts
// valid plaintext JSON for compatibility.
func (e *EncryptedJSONEncoder) Unmarshal(bs []byte, val any) (err error) {
	var (
		jsonBytes []byte
		errs      []error
	)

	// Fall back to treating bs as plaintext JSON if decryption fails.
	if jsonBytes, err = e.decrypt(bs); err != nil {
		errs = append(errs, err)
		jsonBytes = bs
	}

	if err = json.Unmarshal(jsonBytes, val); err != nil {
		errs = append(errs, err)
		return errors.Join(errs...)
	}

	return nil
}

func (e *EncryptedJSONEncoder) getAEAD() (aead cipher.AEAD, err error) {
	if e.aead != nil {
		return e.aead, nil
	}

	var b cipher.Block
	if b, err = aes.NewCipher(e.key); err != nil {
		return nil, fmt.Errorf("create AES cipher: %w", err)
	}

	if aead, err = cipher.NewGCM(b); err != nil {
		return nil, fmt.Errorf("create GCM AEAD: %w", err)
	}

	return aead, nil
}

func (e *EncryptedJSONEncoder) encrypt(in []byte) (out []byte, err error) {
	var aead cipher.AEAD
	if aead, err = e.getAEAD(); err != nil {
		return nil, err
	}

	nonce := make([]byte, aead.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	data := aead.Seal(nil, nonce, in, nil)
	out = append(out, nonce...)
	out = append(out, data...)
	return out, nil
}

func (e *EncryptedJSONEncoder) decrypt(in []byte) (out []byte, err error) {
	var aead cipher.AEAD
	if aead, err = e.getAEAD(); err != nil {
		return nil, err
	}

	split := aead.NonceSize()
	if len(in) < split {
		return nil, fmt.Errorf("ciphertext too short: %d bytes", len(in))
	}

	return aead.Open(nil, in[:split], in[split:], nil)
}
