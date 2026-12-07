package action

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/mojura/enkodo"
)

func Test_Action_MarshalUnmarshal(t *testing.T) {
	type testcase struct {
		name string
		in   Action
	}

	var tests = []testcase{
		{
			name: "unset empty",
			in: Action{
				Type: TypeUnset,
			},
		},
		{
			name: "write with key and value",
			in: Action{
				Type:  TypeWrite,
				Key:   []byte("entry-1"),
				Value: []byte("encoded-payload"),
			},
		},
		{
			name: "write with empty key and value",
			in: Action{
				Type:  TypeWrite,
				Key:   []byte{},
				Value: []byte{},
			},
		},
		{
			name: "delete with key and nil value",
			in: Action{
				Type: TypeDelete,
				Key:  []byte("entry-2"),
			},
		},
		{
			name: "comment with binary payload",
			in: Action{
				Type:  TypeComment,
				Key:   []byte{0x00, 0xff, 0x10},
				Value: []byte{0x01, 0x02, 0x03, 0x04},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				raw []byte
				got Action
				err error
			)

			if raw, err = enkodo.Marshal(&tt.in); err != nil {
				t.Fatalf("unexpected marshal error: %v", err)
			}

			if err = enkodo.Unmarshal(raw, &got); err != nil {
				t.Fatalf("unexpected unmarshal error: %v", err)
			}

			if got.Type != tt.in.Type {
				t.Fatalf("got type %v, want %v", got.Type, tt.in.Type)
			}

			if !bytes.Equal(got.Key, tt.in.Key) {
				t.Fatalf("got key %v, want %v", got.Key, tt.in.Key)
			}

			if !bytes.Equal(got.Value, tt.in.Value) {
				t.Fatalf("got value %v, want %v", got.Value, tt.in.Value)
			}
		})
	}
}

func Test_Action_MarshalEnkodo_Errors(t *testing.T) {
	injectedErr := errors.New("write failure")

	t.Run("nil receiver", func(t *testing.T) {
		var (
			a   *Action
			buf bytes.Buffer
		)

		enc := enkodo.NewWriter(&buf)
		if err := enc.Encode(a); err == nil {
			t.Fatal("expected error for nil receiver, got nil")
		}
	})

	t.Run("nil encoder", func(t *testing.T) {
		a := Action{Type: TypeWrite, Key: []byte("k"), Value: []byte("v")}
		if err := a.MarshalEnkodo(nil); err == nil {
			t.Fatal("expected error for nil encoder, got nil")
		}
	})

	type failCase struct {
		name      string
		failAfter int
	}

	var tests = []failCase{
		{
			name:      "fail on type",
			failAfter: 0,
		},
		{
			name:      "fail on key",
			failAfter: 1,
		},
		{
			name:      "fail on value",
			failAfter: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := Action{
				Type:  TypeWrite,
				Key:   []byte("entry-key"),
				Value: []byte("entry-value"),
			}

			fw := &failingWriter{
				failAfter: tt.failAfter,
				err:       injectedErr,
			}

			err := enkodo.NewWriter(fw).Encode(&a)
			if !errors.Is(err, injectedErr) {
				t.Fatalf("got error %v, want errors.Is(_, %v)", err, injectedErr)
			}
		})
	}
}

func Test_Action_UnmarshalEnkodo_Errors(t *testing.T) {
	injectedErr := errors.New("read failure")

	t.Run("nil receiver", func(t *testing.T) {
		var a *Action
		dec := enkodo.NewReader(bytes.NewReader([]byte{byte(TypeWrite)}))
		if err := dec.Decode(a); err == nil {
			t.Fatal("expected error for nil receiver, got nil")
		}
	})

	t.Run("nil decoder", func(t *testing.T) {
		var a Action
		if err := a.UnmarshalEnkodo(nil); err == nil {
			t.Fatal("expected error for nil decoder, got nil")
		}
	})

	sample := Action{
		Type:  TypeWrite,
		Key:   []byte("entry-key"),
		Value: []byte("entry-value"),
	}

	var (
		encoded []byte
		err     error
	)

	if encoded, err = enkodo.Marshal(&sample); err != nil {
		t.Fatalf("unexpected marshal error: %v", err)
	}

	type truncateCase struct {
		name    string
		raw     []byte
		wantErr error
	}

	var truncateTests = []truncateCase{
		{
			name:    "empty input",
			raw:     nil,
			wantErr: io.EOF,
		},
		{
			name:    "truncated after type",
			raw:     encoded[:1],
			wantErr: io.EOF,
		},
		{
			name:    "truncated mid key",
			raw:     encoded[:3],
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated after key",
			raw:     encoded[:1+1+len(sample.Key)],
			wantErr: io.EOF,
		},
		{
			name:    "truncated mid value",
			raw:     encoded[:len(encoded)-2],
			wantErr: io.ErrUnexpectedEOF,
		},
	}

	for _, tt := range truncateTests {
		t.Run(tt.name, func(t *testing.T) {
			var got Action
			err := enkodo.NewReader(bytes.NewReader(tt.raw)).Decode(&got)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got error %v, want errors.Is(_, %v)", err, tt.wantErr)
			}
		})
	}

	type readerFailCase struct {
		name       string
		failAfter  int
		wantPrefix string
	}

	var readerFailTests = []readerFailCase{
		{
			name:       "reader error on type",
			failAfter:  0,
			wantPrefix: "decode action type:",
		},
		{
			name:       "reader error on key",
			failAfter:  1,
			wantPrefix: "decode action key:",
		},
		{
			name:       "reader error on value",
			failAfter:  2,
			wantPrefix: "decode action value:",
		},
	}

	for _, tt := range readerFailTests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				got    Action
				chunks = [][]byte{
					encoded[:1],
					encoded[1 : 1+1+len(sample.Key)],
					encoded[1+1+len(sample.Key):],
				}
			)

			fr := &failingReader{
				chunks:    chunks,
				failAfter: tt.failAfter,
				err:       injectedErr,
			}

			err := enkodo.NewReader(fr).Decode(&got)
			if !errors.Is(err, injectedErr) {
				t.Fatalf("got error %v, want errors.Is(_, %v)", err, injectedErr)
			}

			if len(err.Error()) < len(tt.wantPrefix) || err.Error()[:len(tt.wantPrefix)] != tt.wantPrefix {
				t.Fatalf("got error %q, want prefix %q", err.Error(), tt.wantPrefix)
			}
		})
	}
}

func Test_Action_ConcurrentMarshalUnmarshal(t *testing.T) {
	const (
		goroutines = 16
		iterations = 50
	)

	template := Action{
		Type:  TypeWrite,
		Key:   []byte("concurrent-key"),
		Value: []byte("concurrent-value"),
	}

	var (
		wg   sync.WaitGroup
		errs = make(chan error, goroutines*iterations)
	)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			for j := 0; j < iterations; j++ {
				src := Action{
					Type:  template.Type,
					Key:   append([]byte(nil), template.Key...),
					Value: append([]byte(nil), template.Value...),
				}

				raw, err := enkodo.Marshal(&src)
				if err != nil {
					errs <- err
					return
				}

				var dst Action
				if err = enkodo.Unmarshal(raw, &dst); err != nil {
					errs <- err
					return
				}

				if dst.Type != src.Type || !bytes.Equal(dst.Key, src.Key) || !bytes.Equal(dst.Value, src.Value) {
					errs <- errors.New("decoded action mismatch")
					return
				}
			}
		}(i)
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent marshal/unmarshal error: %v", err)
		}
	}
}

type failingWriter struct {
	calls     int
	failAfter int
	err       error
}

func (f *failingWriter) Write(p []byte) (n int, err error) {
	if f.calls >= f.failAfter {
		return 0, f.err
	}

	f.calls++
	return len(p), nil
}

type failingReader struct {
	chunks    [][]byte
	index     int
	failAfter int
	err       error
}

func (f *failingReader) ReadByte() (b byte, err error) {
	var buf [1]byte
	if _, err = f.Read(buf[:]); err != nil {
		return 0, err
	}

	return buf[0], nil
}

func (f *failingReader) Read(p []byte) (n int, err error) {
	if f.index >= f.failAfter {
		return 0, f.err
	}

	if f.index >= len(f.chunks) {
		return 0, io.EOF
	}

	n = copy(p, f.chunks[f.index])
	f.chunks[f.index] = f.chunks[f.index][n:]
	if len(f.chunks[f.index]) == 0 {
		f.index++
	}

	return n, nil
}
