package mojura

import "encoding/json"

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
