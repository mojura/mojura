package mojura

import "io"

// Encoder encodes entry payloads to an io.Writer.
type Encoder interface {
	Encode(v any) error
}

// Decoder decodes entry payloads from an io.Reader.
// Decode must support the destination supplied by Mojura, including a pointer
// to a generic pointer value, as encoding/json does.
type Decoder interface {
	Decode(v any) error
}

// NewEncoderFunc constructs an Encoder that writes to w.
type NewEncoderFunc func(w io.Writer) Encoder

// NewDecoderFunc constructs a Decoder that reads from r.
type NewDecoderFunc func(r io.Reader) Decoder
