package mojura

import "io"

// Decoder decodes entry payloads from an io.Reader.
// Decode must support the destination supplied by Mojura, including a pointer
// to a generic pointer value, as encoding/json does.
type Decoder interface {
	Decode(v any) error
}

// NewDecoderFunc constructs a Decoder that reads from r.
type NewDecoderFunc[D Decoder] func(r io.Reader) D
