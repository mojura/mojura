package mojura

import "context"

func makeCall[T Value](ctx context.Context, fn TransactionFn[T]) (c call[T]) {
	c.fn = fn
	c.ctx = ctx
	c.errC = make(chan error, 1)
	return c
}

type call[T Value] struct {
	fn   TransactionFn[T]
	ctx  context.Context
	errC chan error
}

func (c *call[T]) notify(err error) {
	c.fn = nil
	c.ctx = nil
	c.errC <- err
	close(c.errC)
}
