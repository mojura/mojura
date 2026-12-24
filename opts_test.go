package mojura

import (
	"errors"
	"io"
	"reflect"
	"testing"
	"time"

	"github.com/mojura/backend"
)

type stubInitializer struct{}

func (s *stubInitializer) New(filepath string) (backend.Backend, error) {
	return nil, nil
}

func Test_Opts_MakeOpts(t *testing.T) {
	o := MakeOpts("entries", "/tmp/data")
	if o.Name != "entries" {
		t.Fatalf("Name = %q, want %q", o.Name, "entries")
	}

	if o.Dir != "/tmp/data" {
		t.Fatalf("Dir = %q, want %q", o.Dir, "/tmp/data")
	}

	if o.MaxBatchCalls != DefaultMaxBatchCalls {
		t.Fatalf("MaxBatchCalls = %d, want %d", o.MaxBatchCalls, DefaultMaxBatchCalls)
	}

	if o.MaxBatchDuration != DefaultMaxBatchDuration {
		t.Fatalf("MaxBatchDuration = %v, want %v", o.MaxBatchDuration, DefaultMaxBatchDuration)
	}

	if o.RetryBatchFail != DefaultRetryBatchFail {
		t.Fatalf("RetryBatchFail = %v, want %v", o.RetryBatchFail, DefaultRetryBatchFail)
	}

	if o.Initializer == nil {
		t.Fatal("Initializer is nil, want default initializer")
	}

	if o.NewEncoder == nil {
		t.Fatal("NewEncoder is nil, want default encoder")
	}

	if o.NewDecoder == nil {
		t.Fatal("NewDecoder is nil, want default decoder")
	}

	o.RetryBatchFail = false
	if err := o.Validate(); err != nil {
		t.Fatalf("Validate() failed: %v", err)
	}

	if o.RetryBatchFail {
		t.Fatal("RetryBatchFail became true after Validate(), want explicit false preserved")
	}
}

func Test_Opts_Validate(t *testing.T) {
	type testcase struct {
		name    string
		opts    Opts
		wantErr bool
	}

	var tests = []testcase{
		{
			name:    "empty opts",
			opts:    Opts{},
			wantErr: true,
		},
		{
			name:    "missing name",
			opts:    MakeOpts("", "/tmp/data"),
			wantErr: true,
		},
		{
			name:    "missing dir",
			opts:    MakeOpts("entries", ""),
			wantErr: true,
		},
		{
			name: "negative IndexLength",
			opts: func() Opts {
				o := MakeOpts("entries", "/tmp/data")
				o.IndexLength = -1
				return o
			}(),
			wantErr: true,
		},
		{
			name: "negative MaxBatchCalls",
			opts: func() Opts {
				o := MakeOpts("entries", "/tmp/data")
				o.MaxBatchCalls = -1
				return o
			}(),
			wantErr: true,
		},
		{
			name: "negative MaxBatchDuration",
			opts: func() Opts {
				o := MakeOpts("entries", "/tmp/data")
				o.MaxBatchDuration = -time.Millisecond
				return o
			}(),
			wantErr: true,
		},
		{
			name: "NewEncoder without NewDecoder",
			opts: func() Opts {
				o := MakeOpts("entries", "/tmp/data")
				o.NewDecoder = nil
				return o
			}(),
			wantErr: true,
		},
		{
			name: "NewDecoder without NewEncoder",
			opts: func() Opts {
				o := MakeOpts("entries", "/tmp/data")
				o.NewEncoder = nil
				return o
			}(),
			wantErr: true,
		},
		{
			name:    "valid MakeOpts",
			opts:    MakeOpts("entries", "/tmp/data"),
			wantErr: false,
		},
		{
			name: "valid zero numeric defaults",
			opts: func() Opts {
				var o Opts
				o.Name = "entries"
				o.Dir = "/tmp/data"
				return o
			}(),
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := tt.opts
			err := o.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr = %v", err, tt.wantErr)
			}

			if !tt.wantErr {
				if o.IndexLength != DefaultIndexLength {
					t.Fatalf("IndexLength = %d, want %d", o.IndexLength, DefaultIndexLength)
				}

				if o.MaxBatchCalls != DefaultMaxBatchCalls {
					t.Fatalf("MaxBatchCalls = %d, want %d", o.MaxBatchCalls, DefaultMaxBatchCalls)
				}

				if o.MaxBatchDuration != DefaultMaxBatchDuration {
					t.Fatalf("MaxBatchDuration = %v, want %v", o.MaxBatchDuration, DefaultMaxBatchDuration)
				}
			}
		})
	}
	t.Run("missing pair returns sentinel error", func(t *testing.T) {
		onlyEnc := MakeOpts("entries", "/tmp/data")
		onlyEnc.NewDecoder = nil
		if err := onlyEnc.Validate(); !errors.Is(err, ErrEmptyDecoder) {
			t.Fatalf("Validate() error = %v, want %v", err, ErrEmptyDecoder)
		}

		onlyDec := MakeOpts("entries", "/tmp/data")
		onlyDec.NewEncoder = nil
		if err := onlyDec.Validate(); !errors.Is(err, ErrEmptyEncoder) {
			t.Fatalf("Validate() error = %v, want %v", err, ErrEmptyEncoder)
		}
	})
}

func Test_Opts_fill(t *testing.T) {
	customNewEnc := func(w io.Writer) Encoder { return defaultNewEncoder(w) }
	customNewDec := func(r io.Reader) Decoder { return defaultNewDecoder(r) }
	customInit := &stubInitializer{}

	type testcase struct {
		name            string
		opts            Opts
		wantMaxCalls    int
		wantMaxDuration time.Duration
		wantIndexLength int
		wantRetryBatch  bool
		wantCustomEnc   bool
		wantCustomInit  bool
	}

	var tests = []testcase{
		{
			name:            "zero opts gets defaults",
			opts:            Opts{},
			wantMaxCalls:    DefaultMaxBatchCalls,
			wantMaxDuration: DefaultMaxBatchDuration,
			wantIndexLength: DefaultIndexLength,
			wantRetryBatch:  false,
		},
		{
			name: "custom values preserved",
			opts: Opts{
				NewEncoder:       customNewEnc,
				NewDecoder:       customNewDec,
				Initializer:      customInit,
				MaxBatchCalls:    16,
				MaxBatchDuration: 25 * time.Millisecond,
				IndexLength:      12,
				RetryBatchFail:   false,
			},
			wantMaxCalls:    16,
			wantMaxDuration: 25 * time.Millisecond,
			wantIndexLength: 12,
			wantRetryBatch:  false,
			wantCustomEnc:   true,
			wantCustomInit:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := tt.opts
			o.fill()

			if o.NewEncoder == nil {
				t.Fatal("NewEncoder is nil after fill()")
			}

			if o.NewDecoder == nil {
				t.Fatal("NewDecoder is nil after fill()")
			}

			if o.Initializer == nil {
				t.Fatal("Initializer is nil after fill()")
			}

			if tt.wantCustomEnc && reflect.ValueOf(o.NewEncoder).Pointer() != reflect.ValueOf(customNewEnc).Pointer() {
				t.Fatal("NewEncoder was overwritten by fill()")
			}

			if tt.wantCustomEnc && reflect.ValueOf(o.NewDecoder).Pointer() != reflect.ValueOf(customNewDec).Pointer() {
				t.Fatal("NewDecoder was overwritten by fill()")
			}

			if tt.wantCustomInit && o.Initializer != customInit {
				t.Fatal("Initializer was overwritten by fill()")
			}

			if o.MaxBatchCalls != tt.wantMaxCalls {
				t.Fatalf("MaxBatchCalls = %d, want %d", o.MaxBatchCalls, tt.wantMaxCalls)
			}

			if o.MaxBatchDuration != tt.wantMaxDuration {
				t.Fatalf("MaxBatchDuration = %v, want %v", o.MaxBatchDuration, tt.wantMaxDuration)
			}

			if o.IndexLength != tt.wantIndexLength {
				t.Fatalf("IndexLength = %d, want %d", o.IndexLength, tt.wantIndexLength)
			}

			if o.RetryBatchFail != tt.wantRetryBatch {
				t.Fatalf("RetryBatchFail = %v, want %v", o.RetryBatchFail, tt.wantRetryBatch)
			}
		})
	}
}
