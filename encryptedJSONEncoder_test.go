package mojura

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
)

func TestEncryptedJSONEncoder_Marshal_Unmarshal_RoundTrip(t *testing.T) {
	type testvalue struct {
		Foo int    `json:"foo"`
		Bar string `json:"bar"`
	}

	type testcase struct {
		name    string
		key     string
		value   testvalue
		wantErr bool
	}

	tests := []testcase{
		{
			name:  "AES-128 roundtrip",
			key:   "0123456789abcdef", // 16 bytes
			value: testvalue{Foo: 42, Bar: "hello"},
		},
		{
			name:  "AES-192 roundtrip",
			key:   "0123456789abcdefghijklmn", // 24 bytes
			value: testvalue{Foo: -7, Bar: "world"},
		},
		{
			name:  "AES-256 roundtrip",
			key:   "0123456789abcdefghijklmnopqrstuv", // 32 bytes
			value: testvalue{Foo: 0, Bar: "!"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, err := NewEncryptedJSONEncoder(tt.key)
			if err != nil {
				t.Fatalf("could not construct receiver type: %v", err)
			}

			got, gotErr := MakeCodec(e.NewEncoder, e.NewDecoder).Marshal(tt.value)
			if gotErr != nil {
				if !tt.wantErr {
					t.Errorf("Marshal() failed: %v", gotErr)
				}
				return
			}
			if tt.wantErr {
				t.Fatal("Marshal() succeeded unexpectedly")
			}

			var result testvalue
			if err = MakeCodec(e.NewEncoder, e.NewDecoder).Unmarshal(got, &result); err != nil {
				t.Errorf("Unmarshal() failed: %v", err)
			}

			if tt.value != result {
				t.Errorf("Unmarshal() = %v, want %v", result, tt.value)
			}
		})
	}
}

func TestMakeEncryptedJSONEncoder_KeyValidation(t *testing.T) {
	type testcase struct {
		name    string
		key     string
		wantErr bool
	}

	tests := []testcase{
		{name: "too short (15)", key: "0123456789abcdef"[:15], wantErr: true},
		{name: "valid 16", key: "0123456789abcdef"},
		{name: "valid 24", key: "0123456789abcdefghijklmn"},
		{name: "valid 32", key: "0123456789abcdefghijklmnopqrstuv"},
		{name: "too long (33)", key: "0123456789abcdefghijklmnopqrstuvw", wantErr: true},
		{name: "empty", key: "", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewEncryptedJSONEncoder(tt.key)
			if (err != nil) != tt.wantErr {
				t.Fatalf("MakeEncryptedJSONEncoder() error = %v, wantErr = %v", err, tt.wantErr)
			}
		})
	}
}

func TestEncryptedJSONEncoder_BackCompat_PlainJSON(t *testing.T) {
	type testvalue struct {
		Foo int    `json:"foo"`
		Bar string `json:"bar"`
	}

	// Create a valid encoder (key length is correct),
	// but feed Unmarshal with *plain JSON* to exercise the fallback path.
	e, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("could not construct encoder: %v", err)
	}

	want := testvalue{Foo: 77, Bar: "plain"}
	plain, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("json.Marshal() failed: %v", err)
	}

	var got testvalue
	if err := MakeCodec(e.NewEncoder, e.NewDecoder).Unmarshal(plain, &got); err != nil {
		t.Fatalf("Unmarshal() plain JSON failed: %v", err)
	}

	if got != want {
		t.Errorf("Unmarshal() plain JSON = %v, want %v", got, want)
	}
}

func TestEncryptedJSONEncoder_WrongKey_Fails(t *testing.T) {
	type testvalue struct {
		Foo int    `json:"foo"`
		Bar string `json:"bar"`
	}

	e1, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("could not construct encoder e1: %v", err)
	}
	e2, err := NewEncryptedJSONEncoder("abcdef0123456789")
	if err != nil {
		t.Fatalf("could not construct encoder e2: %v", err)
	}

	in := testvalue{Foo: 1, Bar: "x"}
	ct, err := MakeCodec(e1.NewEncoder, e1.NewDecoder).Marshal(in)
	if err != nil {
		t.Fatalf("Marshal() with e1 failed: %v", err)
	}

	var out testvalue
	if err := MakeCodec(e2.NewEncoder, e2.NewDecoder).Unmarshal(ct, &out); err == nil {
		t.Fatal("Unmarshal() with wrong key succeeded unexpectedly")
	}
}

func TestEncryptedJSONEncoder_NonceRandomized(t *testing.T) {
	type testvalue struct {
		Foo int    `json:"foo"`
		Bar string `json:"bar"`
	}

	e, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("could not construct encoder: %v", err)
	}

	v := testvalue{Foo: 99, Bar: "nonce"}
	codec := MakeCodec(e.NewEncoder, e.NewDecoder)
	a, err := codec.Marshal(v)
	if err != nil {
		t.Fatalf("first Marshal() failed: %v", err)
	}
	b, err := codec.Marshal(v)
	if err != nil {
		t.Fatalf("second Marshal() failed: %v", err)
	}

	if bytes.Equal(a, b) {
		t.Errorf("ciphertexts equal for same plaintext; expected different due to random nonce")
	}
}

func TestEncryptedJSONEncoder_TamperDetect(t *testing.T) {
	type testvalue struct {
		Foo int    `json:"foo"`
		Bar string `json:"bar"`
	}

	e, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("could not construct encoder: %v", err)
	}

	orig := testvalue{Foo: 7, Bar: "auth"}
	codec := MakeCodec(e.NewEncoder, e.NewDecoder)
	ct, err := codec.Marshal(orig)
	if err != nil {
		t.Fatalf("Marshal() failed: %v", err)
	}

	if len(ct) == 0 {
		t.Fatal("empty ciphertext")
	}

	// Flip a byte in the ciphertext (avoid the nonce region by flipping near the end).
	ctTampered := append([]byte(nil), ct...)
	ctTampered[len(ctTampered)-1] ^= 0xFF

	var out testvalue
	if err := codec.Unmarshal(ctTampered, &out); err == nil {
		t.Fatal("Unmarshal() succeeded on tampered ciphertext; expected authentication failure")
	}
}

func Test_EncryptedJSONEncoder_KeyValidation_ReturnsNil(t *testing.T) {
	type testcase struct {
		name string
		key  string
	}

	var tests = []testcase{
		{name: "empty", key: ""},
		{name: "short", key: "short"},
		{name: "length 15", key: "0123456789abcde"},
		{name: "length 17", key: "0123456789abcdefg"},
		{name: "length 23", key: "0123456789abcdefghijklm"},
		{name: "length 25", key: "0123456789abcdefghijklmno"},
		{name: "length 31", key: "0123456789abcdefghijklmnopqrstu"},
		{name: "length 33", key: "0123456789abcdefghijklmnopqrstuvw"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			enc, err := NewEncryptedJSONEncoder(tt.key)
			if err == nil {
				t.Fatalf("NewEncryptedJSONEncoder(%d bytes) succeeded unexpectedly", len(tt.key))
			}

			if enc != nil {
				t.Fatalf("NewEncryptedJSONEncoder(%d bytes) returned non-nil encoder on error: %v", len(tt.key), enc)
			}
		})
	}
}

func Test_EncryptedJSONEncoder_ShortInputs(t *testing.T) {
	type testcase struct {
		name    string
		input   string
		target  func() any
		wantErr bool
	}

	var tests = []testcase{
		{
			name:   "empty object",
			input:  "{}",
			target: func() any { return &map[string]any{} },
		},
		{
			name:   "number",
			input:  "1",
			target: func() any { return new(int) },
		},
		{
			name:   "null",
			input:  "null",
			target: func() any { return new(any) },
		},
		{
			name:    "empty string",
			input:   "",
			target:  func() any { return new(map[string]any) },
			wantErr: true,
		},
		{
			name:    "abc",
			input:   "abc",
			target:  func() any { return new(map[string]any) },
			wantErr: true,
		},
	}

	enc, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dst := tt.target()
			err := MakeCodec(enc.NewEncoder, enc.NewDecoder).Unmarshal([]byte(tt.input), dst)
			if (err != nil) != tt.wantErr {
				t.Fatalf("Unmarshal(%q) error = %v, wantErr = %v", tt.input, err, tt.wantErr)
			}

			if tt.wantErr && !strings.Contains(err.Error(), "ciphertext too short") {
				t.Fatalf("Unmarshal(%q) error = %v, want ciphertext too short context", tt.input, err)
			}
		})
	}
}

func Test_EncryptedJSONEncoder_MarshalError(t *testing.T) {
	enc, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	bs, err := MakeCodec(enc.NewEncoder, enc.NewDecoder).Marshal(make(chan int))
	if err == nil {
		t.Fatal("Marshal(chan int) succeeded unexpectedly")
	}

	if bs != nil {
		t.Fatalf("Marshal(chan int) returned non-nil bytes: %v", bs)
	}
}

func Test_EncryptedJSONEncoder_InvalidJSONFallback(t *testing.T) {
	type testcase struct {
		name      string
		input     []byte
		wantCrypt string
	}

	enc, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	var tests = []testcase{
		{
			name:      "non-json >= 12 bytes",
			input:     []byte("not valid ciphertext or json"),
			wantCrypt: "cipher: message authentication failed",
		},
		{
			name:      "non-json < 12 bytes",
			input:     []byte("bad-json"),
			wantCrypt: "ciphertext too short",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out map[string]any
			err := MakeCodec(enc.NewEncoder, enc.NewDecoder).Unmarshal(tt.input, &out)
			if err == nil {
				t.Fatal("Unmarshal() succeeded unexpectedly")
			}

			msg := err.Error()
			if !strings.Contains(msg, tt.wantCrypt) {
				t.Fatalf("Unmarshal() error = %q, want substring %q", msg, tt.wantCrypt)
			}

			if !strings.Contains(msg, "invalid character") {
				t.Fatalf("Unmarshal() error = %q, want json error", msg)
			}
		})
	}
}

func Test_EncryptedJSONEncoder_Concurrent(t *testing.T) {
	type payload struct {
		Index int    `json:"index"`
		Text  string `json:"text"`
	}

	enc, err := NewEncryptedJSONEncoder("0123456789abcdefghijklmnopqrstuv")
	if err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	const (
		goroutines = 12
		iterations = 40
	)

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := range goroutines {
		go func(worker int) {
			defer wg.Done()
			for i := range iterations {
				in := payload{Index: worker*1000 + i, Text: "concurrent"}
				codec := MakeCodec(enc.NewEncoder, enc.NewDecoder)
				bs, err := codec.Marshal(in)
				if err != nil {
					t.Errorf("Marshal() failed: %v", err)
					return
				}

				var out payload
				if err := codec.Unmarshal(bs, &out); err != nil {
					t.Errorf("Unmarshal() failed: %v", err)
					return
				}

				if out != in {
					t.Errorf("Unmarshal() = %+v, want %+v", out, in)
					return
				}
			}
		}(g)
	}

	wg.Wait()
}

func Test_EncryptedJSONEncoder_CachedAndZeroValueFallback(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}

	enc, err := NewEncryptedJSONEncoder("0123456789abcdef")
	if err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	if enc.aead == nil {
		t.Fatal("NewEncryptedJSONEncoder() did not cache AEAD")
	}

	zeroEnc := &EncryptedJSONEncoder{key: []byte("0123456789abcdef")}
	var wg sync.WaitGroup
	wg.Add(4)
	for range 4 {
		go func() {
			defer wg.Done()
			in := payload{Name: "fallback"}
			codec := MakeCodec(zeroEnc.NewEncoder, zeroEnc.NewDecoder)
			bs, err := codec.Marshal(in)
			if err != nil {
				t.Errorf("Marshal() with zero-value AEAD failed: %v", err)
				return
			}

			var out payload
			if err := codec.Unmarshal(bs, &out); err != nil {
				t.Errorf("Unmarshal() with zero-value AEAD failed: %v", err)
				return
			}

			if out != in {
				t.Errorf("Unmarshal() = %+v, want %+v", out, in)
			}
		}()
	}

	wg.Wait()

	invalidZero := &EncryptedJSONEncoder{key: []byte("bad")}
	if _, err := MakeCodec(invalidZero.NewEncoder, invalidZero.NewDecoder).Marshal(payload{Name: "bad"}); err == nil {
		t.Fatal("Marshal() with invalid key succeeded unexpectedly")
	}
}

func Test_EncryptedJSONEncoder_ZeroValueAndInvalidKeyErrors(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}

	type testcase struct {
		name      string
		enc       *EncryptedJSONEncoder
		in        []byte
		wantPlain bool
	}

	var tests = []testcase{
		{
			name: "zero-value encoder",
			enc:  &EncryptedJSONEncoder{},
			in:   []byte("not-json-ciphertext"),
		},
		{
			name: "short key encoder",
			enc:  &EncryptedJSONEncoder{key: []byte("bad")},
			in:   []byte("not-json-ciphertext"),
		},
		{
			name: "long key encoder",
			enc:  &EncryptedJSONEncoder{key: []byte("012345678901234567890123456789012")},
			in:   []byte("not-json-ciphertext"),
		},
		{
			name:      "zero-value encoder falls back to valid plaintext JSON",
			enc:       &EncryptedJSONEncoder{},
			in:        []byte(`{"name":"plain"}`),
			wantPlain: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := tt.enc.getAEAD(); err == nil || !strings.Contains(err.Error(), "create AES cipher:") {
				t.Fatalf("getAEAD() error = %v, want create AES cipher context", err)
			}

			if _, err := tt.enc.encrypt([]byte(`{"name":"x"}`)); err == nil || !strings.Contains(err.Error(), "create AES cipher:") {
				t.Fatalf("encrypt() error = %v, want create AES cipher context", err)
			}

			if _, err := tt.enc.decrypt(tt.in); err == nil || !strings.Contains(err.Error(), "create AES cipher:") {
				t.Fatalf("decrypt() error = %v, want create AES cipher context", err)
			}

			codec := MakeCodec(tt.enc.NewEncoder, tt.enc.NewDecoder)
			if _, err := codec.Marshal(payload{Name: "x"}); err == nil || !strings.Contains(err.Error(), "create AES cipher:") {
				t.Fatalf("Marshal() error = %v, want create AES cipher context", err)
			}

			var out payload
			var err error
			err = codec.Unmarshal(tt.in, &out)
			switch tt.wantPlain {
			case true:
				if err != nil {
					t.Fatalf("Unmarshal(plain) error = %v, want nil", err)
				}

				if out.Name != "plain" {
					t.Fatalf("Unmarshal(plain).Name = %q, want %q", out.Name, "plain")
				}
			default:
				if err == nil {
					t.Fatal("Unmarshal() succeeded unexpectedly")
				}

				if !strings.Contains(err.Error(), "create AES cipher:") || !strings.Contains(err.Error(), "invalid character") {
					t.Fatalf("Unmarshal() error = %q, want joined cipher and json error", err.Error())
				}
			}
		})
	}
}

type errRandReader struct {
	err error
}

func (r errRandReader) Read(_ []byte) (n int, err error) {
	return 0, r.err
}

func Test_EncryptedJSONEncoder_EncryptNonceError(t *testing.T) {
	var (
		enc *EncryptedJSONEncoder
		err error
	)

	if enc, err = NewEncryptedJSONEncoder("0123456789abcdef"); err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	wantErr := errors.New("entropy unavailable")
	origReader := rand.Reader
	rand.Reader = errRandReader{err: wantErr}
	defer func() {
		rand.Reader = origReader
	}()

	if _, err = MakeCodec(enc.NewEncoder, enc.NewDecoder).Marshal(map[string]string{"name": "value"}); !errors.Is(err, wantErr) {
		t.Fatalf("Marshal() error = %v, want %v", err, wantErr)
	}

	if !strings.Contains(err.Error(), "generate nonce:") {
		t.Fatalf("Marshal() error = %q, want generate nonce context", err.Error())
	}
}

func Test_EncryptedJSONEncoder_IOErrors(t *testing.T) {
	var (
		enc *EncryptedJSONEncoder
		err error
	)

	if enc, err = NewEncryptedJSONEncoder("0123456789abcdef"); err != nil {
		t.Fatalf("NewEncryptedJSONEncoder() failed: %v", err)
	}

	writeErr := errors.New("disk full")
	if err = enc.NewEncoder(errWriter{err: writeErr}).Encode(map[string]string{"k": "v"}); !errors.Is(err, writeErr) {
		t.Fatalf("Encode(errWriter) error = %v, want %v", err, writeErr)
	}

	readErr := errors.New("io failure")
	var out map[string]string
	if err = enc.NewDecoder(errReader{err: readErr}).Decode(&out); !errors.Is(err, readErr) {
		t.Fatalf("Decode(errReader) error = %v, want %v", err, readErr)
	}
}
