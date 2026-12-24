package mojura

import (
	"bytes"
	"io"
)

// MakeCodec constructs a Codec from constructor functions matching
// json.NewEncoder and json.NewDecoder.
func MakeCodec[E Encoder, D Decoder](newEncoder NewEncoderFunc[E], newDecoder NewDecoderFunc[D]) (c Codec) {
	if newEncoder != nil {
		c.newEncoder = func(w io.Writer) (enc Encoder) {
			return newEncoder(w)
		}
	}

	if newDecoder != nil {
		c.newDecoder = func(r io.Reader) (dec Decoder) {
			return newDecoder(r)
		}
	}

	return c
}

// Codec pairs encoder and decoder constructors for entry payloads.
type Codec struct {
	newEncoder NewEncoderFunc[Encoder]
	newDecoder NewDecoderFunc[Decoder]
}

// Encode writes v to w using the configured encoder constructor.
func (c Codec) Encode(w io.Writer, v any) (err error) {
	return c.newEncoder(w).Encode(v)
}

// Decode reads from r into v using the configured decoder constructor.
func (c Codec) Decode(r io.Reader, v any) (err error) {
	return c.newDecoder(r).Decode(v)
}

// Marshal encodes v into bytes using the configured encoder constructor.
func (c Codec) Marshal(v any) (bs []byte, err error) {
	var buf bytes.Buffer
	if err = c.Encode(&buf, v); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// Unmarshal decodes bs into v using the configured decoder constructor.
func (c Codec) Unmarshal(bs []byte, v any) (err error) {
	return c.Decode(bytes.NewReader(bs), v)
}

func (c Codec) isZero() (ok bool) {
	return c.newEncoder == nil && c.newDecoder == nil
}
