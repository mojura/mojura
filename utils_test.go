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

type stubIDCursor struct {
	seekID        string
	seekErr       error
	seekRevID     string
	seekRevErr    error
	firstID       string
	firstErr      error
	lastID        string
	lastErr       error
	nextID        string
	nextErr       error
	prevID        string
	prevErr       error
	lastMethod    string
	lastSeekInput string
}

func (s *stubIDCursor) Seek(seekID string) (entryID string, err error) {
	s.lastMethod = "Seek"
	s.lastSeekInput = seekID
	return s.seekID, s.seekErr
}

func (s *stubIDCursor) SeekReverse(seekID string) (entryID string, err error) {
	s.lastMethod = "SeekReverse"
	s.lastSeekInput = seekID
	return s.seekRevID, s.seekRevErr
}

func (s *stubIDCursor) First() (entryID string, err error) {
	s.lastMethod = "First"
	return s.firstID, s.firstErr
}

func (s *stubIDCursor) Last() (entryID string, err error) {
	s.lastMethod = "Last"
	return s.lastID, s.lastErr
}

func (s *stubIDCursor) Next() (entryID string, err error) {
	s.lastMethod = "Next"
	return s.nextID, s.nextErr
}

func (s *stubIDCursor) Prev() (entryID string, err error) {
	s.lastMethod = "Prev"
	return s.prevID, s.prevErr
}

func (s *stubIDCursor) getCurrentRelationshipID() (relationshipID string) { return "" }
func (s *stubIDCursor) seek([]byte) (entryID []byte, err error)           { return nil, nil }
func (s *stubIDCursor) seekReverse([]byte) (entryID []byte, err error)    { return nil, nil }
func (s *stubIDCursor) first() (entryID []byte, err error)                { return nil, nil }
func (s *stubIDCursor) last() (entryID []byte, err error)                 { return nil, nil }
func (s *stubIDCursor) next() (entryID []byte, err error)                 { return nil, nil }
func (s *stubIDCursor) prev() (entryID []byte, err error)                 { return nil, nil }
func (s *stubIDCursor) teardown()                                         {}

type stubValueCursor struct {
	seekVal       *testStruct
	seekErr       error
	seekRevVal    *testStruct
	seekRevErr    error
	firstVal      *testStruct
	firstErr      error
	lastVal       *testStruct
	lastErr       error
	nextVal       *testStruct
	nextErr       error
	prevVal       *testStruct
	prevErr       error
	lastMethod    string
	lastSeekInput string
}

func (s *stubValueCursor) Seek(seekID string) (value *testStruct, err error) {
	s.lastMethod = "Seek"
	s.lastSeekInput = seekID
	return s.seekVal, s.seekErr
}

func (s *stubValueCursor) SeekReverse(seekID string) (value *testStruct, err error) {
	s.lastMethod = "SeekReverse"
	s.lastSeekInput = seekID
	return s.seekRevVal, s.seekRevErr
}

func (s *stubValueCursor) First() (value *testStruct, err error) {
	s.lastMethod = "First"
	return s.firstVal, s.firstErr
}

func (s *stubValueCursor) Last() (value *testStruct, err error) {
	s.lastMethod = "Last"
	return s.lastVal, s.lastErr
}

func (s *stubValueCursor) Next() (value *testStruct, err error) {
	s.lastMethod = "Next"
	return s.nextVal, s.nextErr
}

func (s *stubValueCursor) Prev() (value *testStruct, err error) {
	s.lastMethod = "Prev"
	return s.prevVal, s.prevErr
}

func (s *stubValueCursor) getCurrentRelationshipID() (relationshipID string) { return "" }
func (s *stubValueCursor) teardown()                                         {}

func Test_Utils_getFirstID(t *testing.T) {
	var seekErr = errors.New("seek failed")
	var seekRevErr = errors.New("seek reverse failed")
	var iterErr = errors.New("iter failed")

	type testcase struct {
		name       string
		cursor     *stubIDCursor
		lastID     string
		reverse    bool
		wantID     string
		wantErr    error
		wantMethod string
	}

	var tests = []testcase{
		{
			name:       "forward without lastID",
			cursor:     &stubIDCursor{firstID: "00000001"},
			wantID:     "00000001",
			wantMethod: "First",
		},
		{
			name:       "forward empty returns Break",
			cursor:     &stubIDCursor{firstErr: Break},
			wantErr:    Break,
			wantMethod: "First",
		},
		{
			name:       "reverse without lastID",
			cursor:     &stubIDCursor{lastID: "00000009"},
			reverse:    true,
			wantID:     "00000009",
			wantMethod: "Last",
		},
		{
			name:       "reverse empty returns Break",
			cursor:     &stubIDCursor{lastErr: Break},
			reverse:    true,
			wantErr:    Break,
			wantMethod: "Last",
		},
		{
			name:       "forward seek then next",
			cursor:     &stubIDCursor{seekID: "00000002", nextID: "00000003"},
			lastID:     "00000002",
			wantID:     "00000003",
			wantMethod: "Next",
		},
		{
			name:       "forward seek error stops before next",
			cursor:     &stubIDCursor{seekErr: seekErr, nextID: "00000003"},
			lastID:     "00000002",
			wantErr:    seekErr,
			wantMethod: "Seek",
		},
		{
			name:       "forward seek Break stops before next",
			cursor:     &stubIDCursor{seekErr: Break, nextID: "00000003"},
			lastID:     "00000002",
			wantErr:    Break,
			wantMethod: "Seek",
		},
		{
			name:       "reverse seek then prev",
			cursor:     &stubIDCursor{seekRevID: "00000005", prevID: "00000004"},
			lastID:     "00000005",
			reverse:    true,
			wantID:     "00000004",
			wantMethod: "Prev",
		},
		{
			name:       "reverse seek error stops before prev",
			cursor:     &stubIDCursor{seekRevErr: seekRevErr, prevID: "00000004"},
			lastID:     "00000005",
			reverse:    true,
			wantErr:    seekRevErr,
			wantMethod: "SeekReverse",
		},
		{
			name:       "reverse seek Break stops before prev",
			cursor:     &stubIDCursor{seekRevErr: Break, prevID: "00000004"},
			lastID:     "00000005",
			reverse:    true,
			wantErr:    Break,
			wantMethod: "SeekReverse",
		},
		{
			name:       "reverse next/prev error",
			cursor:     &stubIDCursor{seekRevID: "00000005", prevErr: iterErr},
			lastID:     "00000005",
			reverse:    true,
			wantErr:    iterErr,
			wantMethod: "Prev",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				got string
				err error
			)

			got, err = getFirstID(tt.cursor, tt.lastID, tt.reverse)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("getFirstID() error = %v, want %v", err, tt.wantErr)
			}

			if got != tt.wantID {
				t.Fatalf("getFirstID() = %q, want %q", got, tt.wantID)
			}

			if tt.cursor.lastMethod != tt.wantMethod {
				t.Fatalf("lastMethod = %q, want %q", tt.cursor.lastMethod, tt.wantMethod)
			}
		})
	}
}

func Test_Utils_getFirst(t *testing.T) {
	var (
		seekErr    = errors.New("seek failed")
		seekRevErr = errors.New("seek reverse failed")
		iterErr    = errors.New("iter failed")
		valOne     = newTestStruct("u1", "c1", "g1", "one")
		valTwo     = newTestStruct("u2", "c2", "g2", "two")
	)

	valOne.ID = "00000001"
	valTwo.ID = "00000002"

	type testcase struct {
		name       string
		cursor     *stubValueCursor
		lastID     string
		reverse    bool
		want       *testStruct
		wantErr    error
		wantMethod string
	}

	var tests = []testcase{
		{
			name:       "forward without lastID",
			cursor:     &stubValueCursor{firstVal: valOne},
			want:       valOne,
			wantMethod: "First",
		},
		{
			name:       "forward empty returns Break",
			cursor:     &stubValueCursor{firstErr: Break},
			wantErr:    Break,
			wantMethod: "First",
		},
		{
			name:       "reverse without lastID",
			cursor:     &stubValueCursor{lastVal: valTwo},
			reverse:    true,
			want:       valTwo,
			wantMethod: "Last",
		},
		{
			name:       "reverse empty returns Break",
			cursor:     &stubValueCursor{lastErr: Break},
			reverse:    true,
			wantErr:    Break,
			wantMethod: "Last",
		},
		{
			name:       "forward seek then next",
			cursor:     &stubValueCursor{seekVal: valOne, nextVal: valTwo},
			lastID:     "00000001",
			want:       valTwo,
			wantMethod: "Next",
		},
		{
			name:       "forward seek error stops before next",
			cursor:     &stubValueCursor{seekErr: seekErr, nextVal: valTwo},
			lastID:     "00000001",
			wantErr:    seekErr,
			wantMethod: "Seek",
		},
		{
			name:       "forward seek Break stops before next",
			cursor:     &stubValueCursor{seekErr: Break, nextVal: valTwo},
			lastID:     "00000001",
			wantErr:    Break,
			wantMethod: "Seek",
		},
		{
			name:       "reverse seek then prev",
			cursor:     &stubValueCursor{seekRevVal: valTwo, prevVal: valOne},
			lastID:     "00000002",
			reverse:    true,
			want:       valOne,
			wantMethod: "Prev",
		},
		{
			name:       "reverse seek error stops before prev",
			cursor:     &stubValueCursor{seekRevErr: seekRevErr, prevVal: valOne},
			lastID:     "00000002",
			reverse:    true,
			wantErr:    seekRevErr,
			wantMethod: "SeekReverse",
		},
		{
			name:       "reverse seek Break stops before prev",
			cursor:     &stubValueCursor{seekRevErr: Break, prevVal: valOne},
			lastID:     "00000002",
			reverse:    true,
			wantErr:    Break,
			wantMethod: "SeekReverse",
		},
		{
			name:       "forward next error",
			cursor:     &stubValueCursor{seekVal: valOne, nextErr: iterErr},
			lastID:     "00000001",
			wantErr:    iterErr,
			wantMethod: "Next",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				got *testStruct
				err error
			)

			got, err = getFirst[*testStruct](tt.cursor, tt.lastID, tt.reverse)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("getFirst() error = %v, want %v", err, tt.wantErr)
			}

			if got != tt.want {
				t.Fatalf("getFirst() = %v, want %v", got, tt.want)
			}

			if tt.cursor.lastMethod != tt.wantMethod {
				t.Fatalf("lastMethod = %q, want %q", tt.cursor.lastMethod, tt.wantMethod)
			}
		})
	}
}
