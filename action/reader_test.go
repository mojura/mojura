package action

import (
	"bytes"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
)

func Test_Reader_ForEach_KirokuProducer(t *testing.T) {
	var (
		producerDir = t.TempDir()
		consumerDir = t.TempDir()
		sourceDir   = t.TempDir()
		src         kiroku.Source
		err         error
	)

	if src, err = kiroku.NewIOSource(sourceDir); err != nil {
		t.Fatalf("unexpected IOSource error: %v", err)
	}

	producerOpts := kiroku.MakeOptions(producerDir, "actions")
	var prod *kiroku.Producer
	if prod, err = kiroku.NewProducer(producerOpts, src); err != nil {
		t.Fatalf("unexpected producer error: %v", err)
	}

	err = prod.Transaction(func(txn *kiroku.Transaction) error {
		aw := MakeWriter(txn)
		if err = aw.Write([]byte("k1"), []byte("v1")); err != nil {
			return err
		}

		if err = aw.Write([]byte("k2"), []byte("v2")); err != nil {
			return err
		}

		return aw.Delete([]byte("k1"))
	})
	if err != nil {
		t.Fatalf("unexpected transaction error: %v", err)
	}

	if err = prod.Close(); err != nil {
		t.Fatalf("unexpected producer close error: %v", err)
	}

	var got []Action
	consumerOpts := kiroku.MakeOptions(consumerDir, "actions")
	err = kiroku.NewOneShotConsumer(consumerOpts, src, func(_ kiroku.Type, kr *kiroku.Reader) error {
		ar := MakeReader(kr)
		return ar.ForEach(func(a Action) error {
			got = append(got, Action{
				Type:  a.Type,
				Key:   append([]byte(nil), a.Key...),
				Value: append([]byte(nil), a.Value...),
			})
			return nil
		})
	})
	if err != nil {
		t.Fatalf("unexpected one-shot consumer error: %v", err)
	}

	want := []Action{
		{Type: TypeWrite, Key: []byte("k1"), Value: []byte("v1")},
		{Type: TypeWrite, Key: []byte("k2"), Value: []byte("v2")},
		{Type: TypeDelete, Key: []byte("k1")},
	}

	assertActionsEqual(t, got, want)
}

func Test_Reader_ForEach(t *testing.T) {
	callbackErr := errors.New("callback failed")

	validBlock1 := mustEncodeAction(t, Action{Type: TypeWrite, Key: []byte("a"), Value: []byte("1")})
	validBlock2 := mustEncodeAction(t, Action{Type: TypeDelete, Key: []byte("a")})

	type testcase struct {
		name       string
		stream     []byte
		callbackFn func(call int, a Action) error
		want       []Action
		wantErr    error
		wantAnyErr bool
	}

	var tests = []testcase{
		{
			name:   "empty stream",
			stream: nil,
			want:   nil,
		},
		{
			name:   "multiple valid actions",
			stream: mustEncodeKirokuStream(t, validBlock1, validBlock2),
			want: []Action{
				{Type: TypeWrite, Key: []byte("a"), Value: []byte("1")},
				{Type: TypeDelete, Key: []byte("a")},
			},
		},
		{
			name:   "callback returns custom error",
			stream: mustEncodeKirokuStream(t, validBlock1, validBlock2),
			callbackFn: func(call int, _ Action) error {
				if call == 1 {
					return callbackErr
				}

				return nil
			},
			want: []Action{
				{Type: TypeWrite, Key: []byte("a"), Value: []byte("1")},
			},
			wantErr: callbackErr,
		},
		{
			name:   "callback returns io.EOF and is not swallowed",
			stream: mustEncodeKirokuStream(t, validBlock1, validBlock2),
			callbackFn: func(call int, _ Action) error {
				if call == 1 {
					return io.EOF
				}

				return nil
			},
			want: []Action{
				{Type: TypeWrite, Key: []byte("a"), Value: []byte("1")},
			},
			wantErr: io.EOF,
		},
		{
			name:    "empty action block returns unexpected EOF",
			stream:  mustEncodeKirokuStream(t, []byte{}),
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated action block after type returns unexpected EOF",
			stream:  mustEncodeKirokuStream(t, []byte{byte(TypeWrite)}),
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:    "truncated action block mid-key returns unexpected EOF",
			stream:  mustEncodeKirokuStream(t, []byte{byte(TypeWrite), 5, 'a', 'b'}),
			wantErr: io.ErrUnexpectedEOF,
		},
		{
			name:       "corrupt outer kiroku stream returns error",
			stream:     []byte{10, 'b', 'a', 'd'},
			wantAnyErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				kr  = kiroku.NewReader(bytes.NewReader(tt.stream))
				ar  = MakeReader(kr)
				got []Action
			)

			err := ar.ForEach(func(a Action) error {
				got = append(got, Action{
					Type:  a.Type,
					Key:   append([]byte(nil), a.Key...),
					Value: append([]byte(nil), a.Value...),
				})

				if tt.callbackFn != nil {
					return tt.callbackFn(len(got), a)
				}

				return nil
			})

			switch {
			case tt.wantErr != nil:
				if err == nil {
					t.Fatalf("expected error matching %v, got nil", tt.wantErr)
				}

				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("got error %v, want errors.Is(_, %v)", err, tt.wantErr)
				}

			case tt.wantAnyErr:
				if err == nil {
					t.Fatal("expected error, got nil")
				}

			default:
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			}

			assertActionsEqual(t, got, tt.want)
		})
	}
}

func Test_Reader_ForEach_NilGuards(t *testing.T) {
	kr := kiroku.NewReader(bytes.NewReader(nil))

	type testcase struct {
		name   string
		reader *Reader
		fn     func(Action) error
	}

	var tests = []testcase{
		{
			name:   "nil Reader pointer",
			reader: nil,
			fn:     func(Action) error { return nil },
		},
		{
			name:   "nil kiroku.Reader",
			reader: func() *Reader { r := MakeReader(nil); return &r }(),
			fn:     func(Action) error { return nil },
		},
		{
			name:   "nil callback",
			reader: func() *Reader { r := MakeReader(kr); return &r }(),
			fn:     nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.reader.ForEach(tt.fn); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func Test_Reader_ForEach_Concurrent(t *testing.T) {
	const (
		goroutines = 12
		iterations = 25
	)

	stream := mustEncodeKirokuStream(
		t,
		mustEncodeAction(t, Action{Type: TypeWrite, Key: []byte("k1"), Value: []byte("v1")}),
		mustEncodeAction(t, Action{Type: TypeDelete, Key: []byte("k1")}),
	)

	want := []Action{
		{Type: TypeWrite, Key: []byte("k1"), Value: []byte("v1")},
		{Type: TypeDelete, Key: []byte("k1")},
	}

	var (
		wg   sync.WaitGroup
		errs = make(chan error, goroutines*iterations)
	)

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			for j := 0; j < iterations; j++ {
				ar := MakeReader(kiroku.NewReader(bytes.NewReader(stream)))
				var got []Action
				err := ar.ForEach(func(a Action) error {
					got = append(got, Action{
						Type:  a.Type,
						Key:   append([]byte(nil), a.Key...),
						Value: append([]byte(nil), a.Value...),
					})
					return nil
				})
				if err != nil {
					errs <- err
					return
				}

				if len(got) != len(want) {
					errs <- errors.New("action count mismatch")
					return
				}

				for k := range want {
					if got[k].Type != want[k].Type || !bytes.Equal(got[k].Key, want[k].Key) || !bytes.Equal(got[k].Value, want[k].Value) {
						errs <- errors.New("decoded action mismatch")
						return
					}
				}
			}
		}()
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent reader error: %v", err)
		}
	}
}

func mustEncodeAction(t *testing.T, a Action) (out []byte) {
	t.Helper()

	var err error
	if out, err = enkodo.Marshal(&a); err != nil {
		t.Fatalf("unexpected marshal error: %v", err)
	}

	return out
}

func mustEncodeKirokuStream(t *testing.T, blocks ...[]byte) (out []byte) {
	t.Helper()

	var (
		buf bytes.Buffer
		w   = enkodo.NewWriter(&buf)
	)

	for _, b := range blocks {
		if err := w.Encode(kiroku.Block(b)); err != nil {
			t.Fatalf("unexpected kiroku block encode error: %v", err)
		}
	}

	return buf.Bytes()
}

func assertActionsEqual(t *testing.T, got, want []Action) {
	t.Helper()

	if len(got) != len(want) {
		t.Fatalf("got %d actions, want %d", len(got), len(want))
	}

	for i := range want {
		if got[i].Type != want[i].Type {
			t.Fatalf("action %d: got type %v, want %v", i, got[i].Type, want[i].Type)
		}

		if !bytes.Equal(got[i].Key, want[i].Key) {
			t.Fatalf("action %d: got key %v, want %v", i, got[i].Key, want[i].Key)
		}

		if !bytes.Equal(got[i].Value, want[i].Value) {
			t.Fatalf("action %d: got value %v, want %v", i, got[i].Value, want[i].Value)
		}
	}
}
