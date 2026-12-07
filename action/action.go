package action

import (
	"errors"
	"fmt"

	"github.com/mojura/enkodo"
)

// Action represents a historical action.
type Action struct {
	Type  Type
	Key   []byte
	Value []byte
}

// MarshalEnkodo encodes the action in Enkodo binary format.
func (a *Action) MarshalEnkodo(enc *enkodo.Encoder) (err error) {
	if a == nil {
		return errors.New("cannot marshal nil action")
	}

	if enc == nil {
		return errors.New("cannot marshal action with nil encoder")
	}

	if err = enc.Uint8(uint8(a.Type)); err != nil {
		return fmt.Errorf("encode action type: %w", err)
	}

	if err = enc.Bytes(a.Key); err != nil {
		return fmt.Errorf("encode action key: %w", err)
	}

	if err = enc.Bytes(a.Value); err != nil {
		return fmt.Errorf("encode action value: %w", err)
	}

	return nil
}

// UnmarshalEnkodo decodes the action from Enkodo binary format.
func (a *Action) UnmarshalEnkodo(dec *enkodo.Decoder) (err error) {
	if a == nil {
		return errors.New("cannot unmarshal into nil action")
	}

	if dec == nil {
		return errors.New("cannot unmarshal action with nil decoder")
	}

	var u8 uint8
	if u8, err = dec.Uint8(); err != nil {
		return fmt.Errorf("decode action type: %w", err)
	}

	a.Type = Type(u8)
	if err = dec.Bytes(&a.Key); err != nil {
		return fmt.Errorf("decode action key: %w", err)
	}

	if err = dec.Bytes(&a.Value); err != nil {
		return fmt.Errorf("decode action value: %w", err)
	}

	return nil
}
