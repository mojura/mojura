package mojura

import "io"

// Encoder encodes entry payloads to an io.Writer.
type Encoder interface {
	Encode(v any) error
}

// NewEncoderFunc constructs an Encoder that writes to w.
type NewEncoderFunc func(w io.Writer) Encoder
