package mojura

import (
	"bytes"

	"github.com/mojura/kiroku"
)

type blockBuffer struct {
	blocks [][]byte
}

func (b *blockBuffer) Write(value []byte) (err error) {
	b.blocks = append(b.blocks, bytes.Clone(value))
	return nil
}

func (b *blockBuffer) flush(ktxn *kiroku.Transaction) (err error) {
	for _, block := range b.blocks {
		if err = ktxn.Write(block); err != nil {
			return err
		}
	}

	return nil
}

func (b *blockBuffer) len() (n int) {
	return len(b.blocks)
}
