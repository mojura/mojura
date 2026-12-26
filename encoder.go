package mojura

import "io"

// Encoder encodes entry payloads to an io.Writer.
type Encoder interface {
	Encode(v any) error
}

// NewEncoderFunc constructs a one-shot Encoder that writes to w.
// It may be called concurrently.
type NewEncoderFunc func(w io.Writer) Encoder
