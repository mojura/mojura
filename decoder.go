package mojura

import "io"

// Decoder decodes entry payloads from an io.Reader.
// Decode must support the destination supplied by Mojura, including a pointer
// to a generic pointer value, as encoding/json does.
type Decoder interface {
	Decode(v any) error
}

// NewDecoderFunc constructs a one-shot Decoder that reads from r.
// It may be called concurrently (for example, during parallel bulk snapshot import).
type NewDecoderFunc func(r io.Reader) Decoder
