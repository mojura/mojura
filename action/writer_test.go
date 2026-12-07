package action

import (
	"bytes"
	"errors"
	"testing"

	"github.com/mojura/enkodo"
)

func Test_Writer_WriteAndDelete(t *testing.T) {
	type op struct {
		isDelete bool
		key      []byte
		value    []byte
		want     Action
	}

	type testcase struct {
		name string
		ops  []op
	}

	var tests = []testcase{
		{
			name: "write single entry",
			ops: []op{
				{
					key:   []byte("entry-1"),
					value: []byte("payload-1"),
					want: Action{
						Type:  TypeWrite,
						Key:   []byte("entry-1"),
						Value: []byte("payload-1"),
					},
				},
			},
		},
		{
			name: "write empty key and value",
			ops: []op{
				{
					key:   []byte{},
					value: []byte{},
					want: Action{
						Type:  TypeWrite,
						Key:   []byte{},
						Value: []byte{},
					},
				},
			},
		},
		{
			name: "delete single entry",
			ops: []op{
				{
					isDelete: true,
					key:      []byte("entry-2"),
					want: Action{
						Type: TypeDelete,
						Key:  []byte("entry-2"),
					},
				},
			},
		},
		{
			name: "mixed write and delete sequence",
			ops: []op{
				{
					key:   []byte("alpha"),
					value: []byte("first-value"),
					want: Action{
						Type:  TypeWrite,
						Key:   []byte("alpha"),
						Value: []byte("first-value"),
					},
				},
				{
					isDelete: true,
					key:      []byte("alpha"),
					want: Action{
						Type: TypeDelete,
						Key:  []byte("alpha"),
					},
				},
				{
					key:   []byte("beta"),
					value: []byte("second"),
					want: Action{
						Type:  TypeWrite,
						Key:   []byte("beta"),
						Value: []byte("second"),
					},
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				bw mockBlockWriter
				w  = MakeWriter(&bw)
			)

			for _, step := range tt.ops {
				var err error
				switch step.isDelete {
				case true:
					err = w.Delete(step.key)
				default:
					err = w.Write(step.key, step.value)
				}

				if err != nil {
					t.Fatalf("unexpected writer error: %v", err)
				}
			}

			if len(bw.blocks) != len(tt.ops) {
				t.Fatalf("got %d blocks, want %d", len(bw.blocks), len(tt.ops))
			}

			for i, raw := range bw.blocks {
				var got Action
				if err := enkodo.Unmarshal(raw, &got); err != nil {
					t.Fatalf("block %d unmarshal error: %v", i, err)
				}

				want := tt.ops[i].want
				if got.Type != want.Type {
					t.Fatalf("block %d: got type %v, want %v", i, got.Type, want.Type)
				}

				if !bytes.Equal(got.Key, want.Key) {
					t.Fatalf("block %d: got key %v, want %v", i, got.Key, want.Key)
				}

				if !bytes.Equal(got.Value, want.Value) {
					t.Fatalf("block %d: got value %v, want %v", i, got.Value, want.Value)
				}
			}
		})
	}
}

func Test_Writer_ZeroValueAndErrors(t *testing.T) {
	injectedErr := errors.New("block write failure")

	t.Run("zero-value Writer with BlockWriter initializes buffer", func(t *testing.T) {
		var (
			bw mockBlockWriter
			w  = Writer{w: &bw}
		)

		if err := w.Write([]byte("k1"), []byte("v1")); err != nil {
			t.Fatalf("unexpected write error: %v", err)
		}

		if err := w.Delete([]byte("k1")); err != nil {
			t.Fatalf("unexpected delete error: %v", err)
		}

		if len(bw.blocks) != 2 {
			t.Fatalf("got %d blocks, want 2", len(bw.blocks))
		}

		var got Action
		if err := enkodo.Unmarshal(bw.blocks[0], &got); err != nil {
			t.Fatalf("unexpected unmarshal error: %v", err)
		}

		if got.Type != TypeWrite || !bytes.Equal(got.Key, []byte("k1")) || !bytes.Equal(got.Value, []byte("v1")) {
			t.Fatalf("unexpected decoded action: %+v", got)
		}
	})

	type errCase struct {
		name    string
		writer  *Writer
		wantErr error
	}

	var tests = []errCase{
		{
			name:   "nil receiver",
			writer: nil,
		},
		{
			name:   "nil BlockWriter",
			writer: &Writer{},
		},
		{
			name:    "BlockWriter returns error",
			writer:  func() *Writer { w := MakeWriter(&mockBlockWriter{err: injectedErr}); return &w }(),
			wantErr: injectedErr,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writeErr := tt.writer.Write([]byte("key"), []byte("value"))
			if writeErr == nil {
				t.Fatal("expected Write error, got nil")
			}

			if tt.wantErr != nil && !errors.Is(writeErr, tt.wantErr) {
				t.Fatalf("got Write error %v, want errors.Is(_, %v)", writeErr, tt.wantErr)
			}

			deleteErr := tt.writer.Delete([]byte("key"))
			if deleteErr == nil {
				t.Fatal("expected Delete error, got nil")
			}

			if tt.wantErr != nil && !errors.Is(deleteErr, tt.wantErr) {
				t.Fatalf("got Delete error %v, want errors.Is(_, %v)", deleteErr, tt.wantErr)
			}
		})
	}
}

type mockBlockWriter struct {
	blocks [][]byte
	err    error
}

func (m *mockBlockWriter) Write(value []byte) (err error) {
	if m.err != nil {
		return m.err
	}

	copied := append([]byte(nil), value...)
	m.blocks = append(m.blocks, copied)
	return nil
}
