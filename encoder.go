package mojura

import "io"

// Encoder serializes entry payloads, excluding indexes and metadata.
// Unmarshal must support the destination supplied by Mojura, including a pointer
// to a generic pointer value, as encoding/json does.
type Encoder interface {
	Marshal(any) ([]byte, error)
	Unmarshal([]byte, any) error
}

// StreamEncoder is an optional interface implemented by Encoders that can
// stream directly to an io.Writer and from an io.Reader. When both the
// configured Encoder implements StreamEncoder and the backend Bucket
// supports Read/Write streaming, Mojura streams entry payloads directly
// without intermediate byte-slice allocations.
type StreamEncoder interface {
	Encode(w io.Writer, v any) error
	Decode(r io.Reader, v any) error
}
