package mojura

import "github.com/mojura/kiroku"

type nopBlockWriter struct{}

func (n *nopBlockWriter) Write(value []byte) (err error) {
	return nil
}

func (n *nopBlockWriter) Meta() (m kiroku.Meta) {
	return m
}
