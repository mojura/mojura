package mojura

import (
	"bytes"
	"context"
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

func Test_stripLeadingZeros(t *testing.T) {
	type testcase struct {
		name     string
		value    []byte
		expected []byte
	}

	var tests = []testcase{
		{
			name:     "nil",
			value:    nil,
			expected: nil,
		},
		{
			name:     "empty",
			value:    []byte(""),
			expected: nil,
		},
		{
			name:     "single zero",
			value:    []byte("0"),
			expected: nil,
		},
		{
			name:     "all zeros",
			value:    []byte("00000000"),
			expected: []byte(""),
		},
		{
			name:     "one",
			value:    []byte("00000001"),
			expected: []byte("1"),
		},
		{
			name:     "1337",
			value:    []byte("00001337"),
			expected: []byte("1337"),
		},
		{
			name:     "single leading zero",
			value:    []byte("01234567"),
			expected: []byte("1234567"),
		},
		{
			name:     "no leading zeros",
			value:    []byte("123"),
			expected: []byte("123"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := stripLeadingZeros(tt.value)
			if !bytes.Equal(tt.expected, out) {
				t.Fatalf("stripLeadingZeros(%q) = %q, want %q", tt.value, out, tt.expected)
			}
		})
	}
}

func Test_Utils_recoverCall(t *testing.T) {
	type testcase struct {
		name         string
		fn           TransactionFn[*Entry]
		wantErr      bool
		wantContains string
		wantSentinel error
	}

	sentinelErr := errors.New("callback failure")
	panicErr := errors.New("panic sentinel")

	var tests = []testcase{
		{
			name: "no panic nil return",
			fn: func(txn *Transaction[*Entry]) error {
				return nil
			},
		},
		{
			name: "no panic error passthrough",
			fn: func(txn *Transaction[*Entry]) error {
				return sentinelErr
			},
			wantErr:      true,
			wantSentinel: sentinelErr,
		},
		{
			name: "panic string",
			fn: func(txn *Transaction[*Entry]) error {
				panic("unexpected crash")
			},
			wantErr:      true,
			wantContains: "panic caught: unexpected crash",
		},
		{
			name: "panic error",
			fn: func(txn *Transaction[*Entry]) error {
				panic(panicErr)
			},
			wantErr:      true,
			wantContains: "panic sentinel",
		},
		{
			name: "panic int",
			fn: func(txn *Transaction[*Entry]) error {
				panic(99)
			},
			wantErr:      true,
			wantContains: "99",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := recoverCall[*Entry](nil, tt.fn)
			if (err != nil) != tt.wantErr {
				t.Fatalf("recoverCall() error = %v, wantErr = %v", err, tt.wantErr)
			}

			if tt.wantSentinel != nil && !errors.Is(err, tt.wantSentinel) {
				t.Fatalf("recoverCall() error = %v, want %v", err, tt.wantSentinel)
			}

			if tt.wantContains != "" && !strings.Contains(err.Error(), tt.wantContains) {
				t.Fatalf("recoverCall() error = %q, want substring %q", err.Error(), tt.wantContains)
			}
		})
	}
}

func Test_Utils_isDone(t *testing.T) {
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()

	activeCtx, activeCancel := context.WithCancel(context.Background())
	defer activeCancel()

	type testcase struct {
		name string
		ctx  context.Context
		want bool
	}

	var tests = []testcase{
		{
			name: "nil context",
			ctx:  nil,
			want: false,
		},
		{
			name: "background context",
			ctx:  context.Background(),
			want: false,
		},
		{
			name: "active cancellable context",
			ctx:  activeCtx,
			want: false,
		},
		{
			name: "cancelled context",
			ctx:  cancelledCtx,
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isDone(tt.ctx); got != tt.want {
				t.Fatalf("isDone() = %v, want %v", got, tt.want)
			}
		})
	}
}

func Test_Utils_parseIDAsIndex(t *testing.T) {
	type testcase struct {
		name    string
		id      []byte
		want    uint64
		wantErr bool
	}

	var tests = []testcase{
		{
			name: "nil",
			id:   nil,
			want: 0,
		},
		{
			name: "empty",
			id:   []byte(""),
			want: 0,
		},
		{
			name: "all zeros",
			id:   []byte("00000000"),
			want: 0,
		},
		{
			name: "zero padded",
			id:   []byte("00000042"),
			want: 42,
		},
		{
			name: "valid unpadded",
			id:   []byte("12345"),
			want: 12345,
		},
		{
			name: "max uint64",
			id:   []byte("18446744073709551615"),
			want: math.MaxUint64,
		},
		{
			name:    "non-numeric",
			id:      []byte("000abc"),
			wantErr: true,
		},
		{
			name:    "negative",
			id:      []byte("-1"),
			wantErr: true,
		},
		{
			name:    "overflow",
			id:      []byte("18446744073709551616"),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseIDAsIndex(tt.id)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseIDAsIndex(%q) error = %v, wantErr = %v", tt.id, err, tt.wantErr)
			}

			if got != tt.want {
				t.Fatalf("parseIDAsIndex(%q) = %d, want %d", tt.id, got, tt.want)
			}
		})
	}
}

func Test_Utils_splitAndJoinSeekID(t *testing.T) {
	type splitCase struct {
		name    string
		seekID  []byte
		wantRel []byte
		wantID  []byte
	}

	var splitTests = []splitCase{
		{
			name:    "nil",
			seekID:  nil,
			wantRel: nil,
			wantID:  nil,
		},
		{
			name:    "empty",
			seekID:  []byte(""),
			wantRel: nil,
			wantID:  nil,
		},
		{
			name:    "missing delimiter",
			seekID:  []byte("rel1"),
			wantRel: []byte("rel1"),
			wantID:  nil,
		},
		{
			name:    "relationship and entry",
			seekID:  []byte("rel1::00000001"),
			wantRel: []byte("rel1"),
			wantID:  []byte("00000001"),
		},
		{
			name:    "entry containing delimiter",
			seekID:  []byte("rel1::a::b"),
			wantRel: []byte("rel1"),
			wantID:  []byte("a::b"),
		},
		{
			name:    "empty relationship",
			seekID:  []byte("::00000001"),
			wantRel: []byte(""),
			wantID:  []byte("00000001"),
		},
		{
			name:    "empty entry",
			seekID:  []byte("rel1::"),
			wantRel: []byte("rel1"),
			wantID:  []byte(""),
		},
	}

	for _, tt := range splitTests {
		t.Run("split/"+tt.name, func(t *testing.T) {
			gotRel, gotID := splitSeekID(tt.seekID)
			if !bytes.Equal(gotRel, tt.wantRel) {
				t.Fatalf("splitSeekID(%q) rel = %q, want %q", tt.seekID, gotRel, tt.wantRel)
			}

			if !bytes.Equal(gotID, tt.wantID) {
				t.Fatalf("splitSeekID(%q) entry = %q, want %q", tt.seekID, gotID, tt.wantID)
			}
		})
	}

	type joinCase struct {
		name  string
		relID string
		id    string
		want  string
	}

	var joinTests = []joinCase{
		{
			name:  "both non-empty",
			relID: "user_1",
			id:    "00000001",
			want:  "user_1::00000001",
		},
		{
			name:  "empty relationship",
			relID: "",
			id:    "00000001",
			want:  "::00000001",
		},
		{
			name:  "empty entry",
			relID: "user_1",
			id:    "",
			want:  "user_1::",
		},
		{
			name:  "both empty",
			relID: "",
			id:    "",
			want:  "::",
		},
	}

	for _, tt := range joinTests {
		t.Run("join/"+tt.name, func(t *testing.T) {
			got := joinSeekID(tt.relID, tt.id)
			if got != tt.want {
				t.Fatalf("joinSeekID(%q, %q) = %q, want %q", tt.relID, tt.id, got, tt.want)
			}

			rel, id := splitSeekID([]byte(got))
			if string(rel) != tt.relID || string(id) != tt.id {
				t.Fatalf("roundtrip splitSeekID(%q) = (%q, %q), want (%q, %q)", got, rel, id, tt.relID, tt.id)
			}
		})
	}
}

func Test_Utils_setEssentialValues(t *testing.T) {
	type testcase struct {
		name           string
		entryID        []byte
		initialCreated int64
		wantCreated    int64
	}

	var tests = []testcase{
		{
			name:           "sets CreatedAt when zero",
			entryID:        []byte("00000001"),
			initialCreated: 0,
		},
		{
			name:           "preserves existing CreatedAt",
			entryID:        []byte("custom-id"),
			initialCreated: 1600000000,
			wantCreated:    1600000000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := time.Now().Unix()
			e := &Entry{CreatedAt: tt.initialCreated}
			setEssentialValues(tt.entryID, e)
			after := time.Now().Unix()

			if e.GetID() != string(tt.entryID) {
				t.Fatalf("GetID() = %q, want %q", e.GetID(), string(tt.entryID))
			}

			if e.GetUpdatedAt() < before || e.GetUpdatedAt() > after {
				t.Fatalf("GetUpdatedAt() = %d, want between %d and %d", e.GetUpdatedAt(), before, after)
			}

			if e.GetCreatedAt() > e.GetUpdatedAt() {
				t.Fatalf("CreatedAt (%d) > UpdatedAt (%d)", e.GetCreatedAt(), e.GetUpdatedAt())
			}

			if tt.initialCreated == 0 {
				if e.GetCreatedAt() != e.GetUpdatedAt() {
					t.Fatalf("CreatedAt = %d, want UpdatedAt (%d)", e.GetCreatedAt(), e.GetUpdatedAt())
				}
			} else if e.GetCreatedAt() != tt.wantCreated {
				t.Fatalf("CreatedAt = %d, want %d", e.GetCreatedAt(), tt.wantCreated)
			}
		})
	}
}

func Test_Utils_closeSema(t *testing.T) {
	t.Run("nil channel", func(t *testing.T) {
		closeSema(nil)
	})

	t.Run("open channel", func(t *testing.T) {
		ch := make(chan struct{})
		closeSema(ch)
		select {
		case _, ok := <-ch:
			if ok {
				t.Fatal("expected channel to be closed")
			}
		default:
			t.Fatal("expected closed channel read to succeed immediately")
		}
	})
}

func Test_Utils_getRelationshipsAsBytes(t *testing.T) {
	type testcase struct {
		name string
		in   []string
		want [][]byte
	}

	var tests = []testcase{
		{
			name: "nil",
			in:   nil,
			want: nil,
		},
		{
			name: "empty",
			in:   []string{},
			want: nil,
		},
		{
			name: "multiple",
			in:   []string{"users", "contacts", ""},
			want: [][]byte{[]byte("users"), []byte("contacts"), []byte("")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := getRelationshipsAsBytes(tt.in)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("getRelationshipsAsBytes(%v) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}
