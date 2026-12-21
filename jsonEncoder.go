package mojura

import (
	"encoding/json"
	"io"
)

var (
	_ Encoder       = &JSONEncoder{}
	_ StreamEncoder = &JSONEncoder{}
)

// JSONEncoder represents a JSON encoder
type JSONEncoder struct{}

// Marshal is an encoding helper method
func (j *JSONEncoder) Marshal(value any) (bs []byte, err error) {
	return json.Marshal(value)
}

// Unmarshal is a decoding helper method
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
