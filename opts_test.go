package mojura

import (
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

	if o.Encoder == nil {
		t.Fatal("Encoder is nil, want default encoder")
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
}

func Test_Opts_fill(t *testing.T) {
	customEnc := &JSONEncoder{}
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
				Encoder:          customEnc,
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

			if o.Encoder == nil {
				t.Fatal("Encoder is nil after fill()")
			}

			if o.Initializer == nil {
				t.Fatal("Initializer is nil after fill()")
			}

			if tt.wantCustomEnc && o.Encoder != customEnc {
				t.Fatal("Encoder was overwritten by fill()")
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
