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

// NewEncoder constructs an Encoder that JSON-encodes values, encrypts them with
// AES-GCM using a random nonce, and writes the ciphertext to w.
func (e *EncryptedJSONEncoder) NewEncoder(w io.Writer) (out Encoder) {
	var ew encryptedJSONWriter
	ew.e = e
	ew.w = w
	return &ew
}

// NewDecoder constructs a Decoder that reads from r, decrypts AES-GCM ciphertext,
// and decodes JSON into the destination. If decryption fails, it accepts valid
// plaintext JSON for compatibility.
func (e *EncryptedJSONEncoder) NewDecoder(r io.Reader) (out Decoder) {
	var er encryptedJSONReader
	er.e = e
	er.r = r
	return &er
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

	nonceSize := aead.NonceSize()
	out = make([]byte, nonceSize, nonceSize+len(in)+aead.Overhead())
	if _, err = io.ReadFull(rand.Reader, out); err != nil {
		return nil, fmt.Errorf("generate nonce: %w", err)
	}

	return aead.Seal(out, out, in, nil), nil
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

type encryptedJSONWriter struct {
	e *EncryptedJSONEncoder
	w io.Writer
}

func (w *encryptedJSONWriter) Encode(v any) (err error) {
	var (
		marshalled []byte
		encrypted  []byte
	)

	if marshalled, err = json.Marshal(v); err != nil {
		return err
	}

	if encrypted, err = w.e.encrypt(marshalled); err != nil {
		return err
	}

	if _, err = w.w.Write(encrypted); err != nil {
		return fmt.Errorf("write encrypted payload: %w", err)
	}

	return nil
}

type encryptedJSONReader struct {
	e *EncryptedJSONEncoder
	r io.Reader
}

func (r *encryptedJSONReader) Decode(v any) (err error) {
	var (
		bs        []byte
		jsonBytes []byte
		errs      []error
	)

	if bs, err = io.ReadAll(r.r); err != nil {
		return fmt.Errorf("read encrypted payload: %w", err)
	}

	// Fall back to treating bs as plaintext JSON if decryption fails.
	if jsonBytes, err = r.e.decrypt(bs); err != nil {
		errs = append(errs, err)
		jsonBytes = bs
	}

	if err = json.Unmarshal(jsonBytes, v); err != nil {
		errs = append(errs, err)
		return errors.Join(errs...)
	}

	return nil
}
