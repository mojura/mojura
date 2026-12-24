package mojura

import (
	"errors"
	"fmt"
	"time"

	"github.com/mojura-backends/kura"
	"github.com/mojura/backend"
	"github.com/mojura/kiroku"
	"github.com/mojura/mojura/action"
)

const (
	// DefaultMaxBatchCalls is the default maximum number of calls a batch will take.
	DefaultMaxBatchCalls = 1024
	// DefaultMaxBatchDuration is the default maximum duration a batch will take to collect calls.
	DefaultMaxBatchDuration = time.Millisecond * 10
	// DefaultRetryBatchFail is the default retry setting applied by MakeOpts.
	DefaultRetryBatchFail = true
	// DefaultIndexLength is the default index length.
	DefaultIndexLength = 8
)

var (
	// ErrEmptyEncoder is returned when NewDecoder is set without NewEncoder.
	ErrEmptyEncoder = errors.New("invalid encoder, cannot be empty")
	// ErrEmptyDecoder is returned when NewEncoder is set without NewDecoder.
	ErrEmptyDecoder = errors.New("invalid decoder, cannot be empty")
)

var defaultOpts = Opts{
	MaxBatchCalls:    DefaultMaxBatchCalls,
	MaxBatchDuration: DefaultMaxBatchDuration,
	RetryBatchFail:   DefaultRetryBatchFail,

	Initializer: kura.New(),
	NewEncoder:  defaultNewEncoder,
	NewDecoder:  defaultNewDecoder,
}

// MakeOpts initializes Opts with Name, Dir, and defaults including RetryBatchFail.
// Create dir before opening a database with the default backend.
func MakeOpts(name, dir string) (o Opts) {
	o = defaultOpts
	o.Name = name
	o.Dir = dir
	return o
}

// Opts configures a Mojura instance. TOML tags do not provide a configuration loader.
type Opts struct {
	// Options holds the embedded Kiroku name, paths, and history/consumer settings.
	kiroku.Options

	// IndexLength is the minimum decimal ID width; zero becomes 8.
	IndexLength int `toml:"index_length"`
	// MaxBatchCalls is the size trigger for flushing a batch; zero becomes 1024.
	MaxBatchCalls int `toml:"max_batch_calls"`
	// MaxBatchDuration is the flush timer; zero becomes 10 milliseconds.
	MaxBatchDuration time.Duration `toml:"max_batch_duration"`

	// RetryBatchFail retries earlier callbacks after a later callback fails; MakeOpts sets it to true.
	RetryBatchFail bool `toml:"retry_batch_fail"`
	// IsMirror rejects public writes and consumes Source when one is configured.
	IsMirror bool `toml:"is_mirror"`
	// IgnoreEmptyRelationshipKeys is unused; empty relationship IDs are always skipped.
	IgnoreEmptyRelationshipKeys bool `toml:"ignore_empty_relationship_keys"`

	// Initializer opens the backend; nil selects the default Kura adapter.
	Initializer backend.Initializer
	// NewEncoder constructs an Encoder for entry payloads; nil selects JSON when NewDecoder is also nil.
	NewEncoder NewEncoderFunc
	// NewDecoder constructs a Decoder for entry payloads; nil selects JSON when NewEncoder is also nil.
	NewDecoder NewDecoderFunc

	// OnImport runs after a successful backend import; consume its reader during the callback.
	OnImport func(kiroku.Type, *action.Reader)

	// Source imports/exports Kiroku history. Nil does not configure a retained backup.
	Source kiroku.Source
	// Logger receives Mojura and forwarded Kiroku messages; nil selects NewLogger.
	Logger Logger
}

// Validate fills zero-value defaults and validates numeric settings and embedded Kiroku options.
// Name and Dir must be non-empty.
func (o *Opts) Validate() (err error) {
	if o.IndexLength < 0 {
		return fmt.Errorf("invalid IndexLength %d: cannot be negative", o.IndexLength)
	}

	if o.MaxBatchCalls < 0 {
		return fmt.Errorf("invalid MaxBatchCalls %d: cannot be negative", o.MaxBatchCalls)
	}

	if o.MaxBatchDuration < 0 {
		return fmt.Errorf("invalid MaxBatchDuration %v: cannot be negative", o.MaxBatchDuration)
	}

	switch {
	case o.NewEncoder != nil && o.NewDecoder == nil:
		return ErrEmptyDecoder
	case o.NewEncoder == nil && o.NewDecoder != nil:
		return ErrEmptyEncoder
	}

	o.fill()
	return o.Options.Validate()
}

func (o *Opts) fill() {
	if o.NewEncoder == nil && o.NewDecoder == nil {
		o.NewEncoder = defaultOpts.NewEncoder
		o.NewDecoder = defaultOpts.NewDecoder
	}

	if o.Initializer == nil {
		o.Initializer = defaultOpts.Initializer
	}

	if o.MaxBatchCalls == 0 {
		o.MaxBatchCalls = DefaultMaxBatchCalls
	}

	if o.MaxBatchDuration == 0 {
		o.MaxBatchDuration = DefaultMaxBatchDuration
	}

	if o.IndexLength == 0 {
		o.IndexLength = DefaultIndexLength
	}
}
