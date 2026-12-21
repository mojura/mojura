package mojura

import (
	"encoding/json"
	"io"
)

var (
	_ Encoder       = &JSONEncoder{}
	_ StreamEncoder = &JSONEncoder{}
)

// JSONEncoder encodes and decodes entry payloads as JSON.
type JSONEncoder struct{}

// Marshal encodes value as JSON.
func (j *JSONEncoder) Marshal(value any) (bs []byte, err error) {
	return json.Marshal(value)
}

// Unmarshal decodes JSON bytes into val.
func (j *JSONEncoder) Unmarshal(bs []byte, val any) (err error) {
	return json.Unmarshal(bs, val)
}

// Encode writes the JSON encoding of v to w.
func (j *JSONEncoder) Encode(w io.Writer, v any) (err error) {
	return json.NewEncoder(w).Encode(v)
}

// Decode reads the JSON-encoded value from r and stores it in v.
func (j *JSONEncoder) Decode(r io.Reader, v any) (err error) {
	return json.NewDecoder(r).Decode(v)
}
