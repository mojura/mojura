package mojura

import (
	"context"
	"sync"
)

func newContextContainer(ctx context.Context) (out *contextContainer) {
	out = &contextContainer{
		ctx:  ctx,
		done: make(chan struct{}),
	}

	out.startWaiter(ctx)
	return out
}

type contextContainer struct {
	mux sync.RWMutex

	ctx    context.Context
	cancel chan struct{}
	done   chan struct{}

	err        error
	closed     bool
	doneClosed bool
}

func (c *contextContainer) isDone() (err error) {
	c.mux.RLock()
	defer c.mux.RUnlock()
	// Check to see if container is closed or context is done
	if !c.closed && !isDone(c.ctx) {
		// Context is not done, return
		return nil
	}

	// Attempt to get error from context
	if c.ctx != nil {
		if err = c.ctx.Err(); err != nil {
			// Context has an error, return
			return err
		}
	}

	// Set error as default cancelled error
	return ErrContextCancelled
}

func (c *contextContainer) startWaiter(ctx context.Context) {
	if ctx == nil || ctx.Done() == nil {
		return
	}

	cancel := make(chan struct{})
	c.cancel = cancel
	go c.waitForClose(ctx, cancel)
}

func (c *contextContainer) cancelCurrent() {
	if c.cancel == nil {
		return
	}

	close(c.cancel)
	c.cancel = nil
}

func (c *contextContainer) closeDone() {
	if c.doneClosed {
		return
	}

	c.doneClosed = true
	closeSema(c.done)
}

func (c *contextContainer) update(ctx context.Context) (ok bool) {
	c.mux.Lock()
	defer c.mux.Unlock()
	if c.closed {
		return false
	}

	// Cancel current context waiter if exists
	c.cancelCurrent()

	if c.doneClosed {
		c.err = nil
		c.done = make(chan struct{})
		c.doneClosed = false
	}

	// Set context
	c.ctx = ctx
	c.startWaiter(ctx)
	return true
}

func (c *contextContainer) setContext(ctx context.Context) {
	c.update(ctx)
}

func (c *contextContainer) waitForClose(ctx context.Context, cancel chan struct{}) {
	select {
	case <-ctx.Done():
		c.mux.Lock()
		if !c.closed && c.cancel == cancel {
			c.err = ctx.Err()
			c.closeDone()
			c.cancel = nil
		}

		c.mux.Unlock()
	case <-cancel:
	}
}

func (c *contextContainer) Done() (out <-chan struct{}) {
	c.mux.RLock()
	defer c.mux.RUnlock()
	return c.done
}

func (c *contextContainer) Err() (err error) {
	c.mux.RLock()
	defer c.mux.RUnlock()
	return c.err
}

func (c *contextContainer) Close() {
	c.mux.Lock()
	defer c.mux.Unlock()
	if c.closed {
		return
	}

	c.closed = true
	c.cancelCurrent()
	c.closeDone()
}
