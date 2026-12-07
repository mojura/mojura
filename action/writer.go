package action

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/mojura/enkodo"
)

// MakeWriter creates an action encoder writing blocks to w.
func MakeWriter(w BlockWriter) (out Writer) {
	out.buf = bytes.NewBuffer(nil)
	out.w = w
	return out
}

// Writer encodes write and delete actions. It is not safe for concurrent use,
// and reuses an internal buffer across calls; its BlockWriter must not retain
// the slice passed to Write after returning.
type Writer struct {
	buf *bytes.Buffer
	w   BlockWriter
}

// Write appends an action containing entryID and an already encoded value.
func (w *Writer) Write(entryID, value []byte) (err error) {
	return w.addBlock(TypeWrite, entryID, value)
}

// Delete appends a deletion action for entryID.
func (w *Writer) Delete(entryID []byte) (err error) {
	return w.addBlock(TypeDelete, entryID, nil)
}

func (w *Writer) addBlock(t Type, entryID, value []byte) (err error) {
	if w == nil || w.w == nil {
		return errors.New("cannot write action with nil writer")
	}

	if w.buf == nil {
		w.buf = bytes.NewBuffer(nil)
	}

	var a Action
	a.Key = entryID
	a.Value = value
	a.Type = t

	w.buf.Reset()
	if err = enkodo.NewWriter(w.buf).Encode(&a); err != nil {
		return fmt.Errorf("encode action: %w", err)
	}

	if err = w.w.Write(w.buf.Bytes()); err != nil {
		return fmt.Errorf("write action block: %w", err)
	}

	return nil
}
