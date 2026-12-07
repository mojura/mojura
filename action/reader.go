package action

import (
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/mojura/enkodo"
	"github.com/mojura/kiroku"
)

// MakeReader wraps a Kiroku reader for decoding Mojura history actions.
func MakeReader(kr *kiroku.Reader) (r Reader) {
	r.r = kr
	return r
}

// Reader decodes actions from a Kiroku reader during its owning callback.
type Reader struct {
	r *kiroku.Reader
}

// ForEach decodes every action and calls fn, treating end-of-stream io.EOF as normal completion.
func (r *Reader) ForEach(fn func(Action) error) (err error) {
	if r == nil || r.r == nil {
		return errors.New("cannot iterate actions with nil reader")
	}

	if fn == nil {
		return errors.New("cannot iterate actions with nil callback")
	}

	var (
		decodeErr error
		cbErr     error
	)

	err = r.r.ForEach(0, func(b kiroku.Block) error {
		var a Action
		rdr := bytes.NewReader(b)
		if decodeErr = enkodo.NewReader(rdr).Decode(&a); decodeErr != nil {
			if errors.Is(decodeErr, io.EOF) {
				decodeErr = fmt.Errorf("decoding action: %w", io.ErrUnexpectedEOF)
				return decodeErr
			}

			decodeErr = fmt.Errorf("decoding action: %w", decodeErr)
			return decodeErr
		}

		if cbErr = fn(a); cbErr != nil {
			return cbErr
		}

		return nil
	})

	if cbErr != nil {
		return cbErr
	}

	if decodeErr != nil {
		return decodeErr
	}

	if err == nil || errors.Is(err, io.EOF) {
		return nil
	}

	return fmt.Errorf("error reading actions: %w", err)
}
