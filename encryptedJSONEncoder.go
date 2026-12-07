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

var _ Encoder = &EncryptedJSONEncoder{} // compile-time check that EncryptedJSONEncoder satisfies Encoder

// NewEncryptedJSONEncoder constructs an AES-GCM encoder for JSON entry payloads.
// key must contain exactly 16, 24, or 32 raw bytes; it is not decoded or derived.
// On error, the returned encoder must not be used.
func NewEncryptedJSONEncoder(key string) (out *EncryptedJSONEncoder, err error) {
	var enc EncryptedJSONEncoder
	// Validate key length against the three AES block cipher key sizes.
	switch len(key) {
	case 16, 24, 32:
		// Convert the string key to a byte slice and assign it.
		// AES requires raw bytes, so this conversion is expected and safe.
		enc.key = []byte(key)
	default:
		// Reject invalid key lengths to prevent implicit resizing or insecure padding.
		// Fail fast to avoid unpredictable encryption behavior.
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
	// Marshal the Go value into JSON first
	var marshalled []byte
	if marshalled, err = json.Marshal(value); err != nil {
		return nil, err
	}

	// Encrypt the JSON bytes and return them
	return e.encrypt(marshalled)
}

// Unmarshal decrypts bs and decodes JSON into val. If decryption fails, it accepts
// valid plaintext JSON for compatibility.
func (e *EncryptedJSONEncoder) Unmarshal(bs []byte, val any) (err error) {
	// Declare local vars for decrypted data and collected errors
	var (
		jsonBytes []byte
		errs      []error
	)

	// Try to decrypt the provided bytes
	// If decryption fails, fall back to treating bs as raw JSON
	if jsonBytes, err = e.decrypt(bs); err != nil {
		errs = append(errs, err)
		jsonBytes = bs
	}

	// Attempt to unmarshal the decrypted (or raw) JSON bytes into val
	if err = json.Unmarshal(jsonBytes, val); err != nil {
		errs = append(errs, err)
		// Return a joined error if any step failed
		return errors.Join(errs...)
	}

	return nil
}

func (e *EncryptedJSONEncoder) getAEAD() (aead cipher.AEAD, err error) {
	if e.aead != nil {
		return e.aead, nil
	}

	// Create an AES block cipher using the provided key
	var b cipher.Block
	if b, err = aes.NewCipher(e.key); err != nil {
		return nil, fmt.Errorf("create AES cipher: %w", err)
	}

	// Create a GCM AEAD cipher for authenticated encryption/decryption
	if aead, err = cipher.NewGCM(b); err != nil {
		return nil, fmt.Errorf("create GCM AEAD: %w", err)
	}

	return aead, nil
}

// encrypt encrypts the provided plaintext bytes using AES-GCM
func (e *EncryptedJSONEncoder) encrypt(in []byte) (out []byte, err error) {
	var aead cipher.AEAD
	if aead, err = e.getAEAD(); err != nil {
		return nil, err
	}

	// Generate a random nonce of the correct size for this AEAD instance
	nonce := make([]byte, aead.NonceSize())
	if _, err = io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	// Encrypt (Seal) the input data with AES-GCM
	// The output includes both ciphertext and authentication tag
	data := aead.Seal(nil, nonce, in, nil)

	// Concatenate nonce and ciphertext into a single slice for storage
	out = append(out, nonce...)
	out = append(out, data...)
	return out, nil
}

// decrypt decrypts bytes produced by encrypt()
func (e *EncryptedJSONEncoder) decrypt(in []byte) (out []byte, err error) {
	var aead cipher.AEAD
	if aead, err = e.getAEAD(); err != nil {
		return nil, err
	}

	// Split the input into nonce and ciphertext
	split := aead.NonceSize()
	if len(in) < split {
		return nil, fmt.Errorf("ciphertext too short: %d bytes", len(in))
	}

	// Decrypt and verify the data using AES-GCM
	// If authentication fails, an error is returned
	return aead.Open(nil, in[:split], in[split:], nil)
}
