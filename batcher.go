package mojura

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/gdbu/errors"
)

func newBatcher[T Value](m *Mojura[T]) (out *batcher[T]) {
	var b batcher[T]
	b.m = m
	return &b
}

type batcher[T Value] struct {
	mux sync.Mutex

	m *Mojura[T]

	timer  *time.Timer
	calls  []call[T]
	closed bool
}

func (b *batcher[T]) performCalls(txn *Transaction[T], cs calls[T]) (failIndex int, err error) {
	defer txn.cc.setContext(context.Background())

	for i, c := range cs {
		if c.ctx != nil {
			if err = c.ctx.Err(); err != nil {
				return i, err
			}
		}

		// Update transaction context
		txn.cc.setContext(c.ctx)

		// Pass call func to recoverCall
		if err = recoverCall(txn, c.fn); err != nil {
			return i, err
		}
	}

	return -1, nil
}

func (b *batcher[T]) clearTimer() {
	if b.timer == nil {
		return
	}

	// Stop timer
	b.timer.Stop()

	// Clear timer
	b.timer = nil
}

func (b *batcher[T]) detachCalls() (cs calls[T]) {
	b.clearTimer()
	if len(b.calls) == 0 {
		return nil
	}

	cs = make(calls[T], len(b.calls))
	copy(cs, b.calls)
	clear(b.calls)
	b.calls = b.calls[:0]
	return cs
}

// run performs the transactions in the batch and communicates results
// back to Mojura.Batch.
func (b *batcher[T]) run(cs calls[T]) {
	if len(cs) == 0 {
		// We have no calls to run, bail out
		return
	}

	var (
		failIndex = -1
		err       error
	)

	err = b.m.Transaction(context.Background(), func(txn *Transaction[T]) (err error) {
		failIndex, err = b.performCalls(txn, cs)
		return err
	})

	// Check to see if we had no failures in our batch
	if failIndex == -1 {
		// Notify all calls of transaction completion
		cs.notifyAll(err)
		return
	}

	b.handleError(cs, failIndex, err)
}

func (b *batcher[T]) handleError(cs calls[T], failIndex int, err error) {
	// Create group for successful calls
	successful := cs[:failIndex]

	// Attempt to retry the successful group before the failing call
	b.retry(successful, err)

	// Send error down error channel to call who caused issue
	cs[failIndex].notify(err)

	// Create group for remaining calls
	remaining := cs[failIndex+1:]

	// Run the remaining calls
	b.run(remaining)
}

func (b *batcher[T]) retry(cs calls[T], err error) {
	switch b.m.opts.RetryBatchFail {
	case true:
		// Re-run the successful portion
		// Note: This is expected to pass
		b.run(cs)
	default:
		var groupErr = fmt.Errorf("error occurred within batch, but not within this request: %w", err)
		// Notify group
		cs.notifyAll(groupErr)
	}
}

// Append appends a batched transaction call and returns its result channel.
func (b *batcher[T]) Append(ctx context.Context, fn TransactionFn[T]) (errC chan error) {
	b.mux.Lock()
	if b.closed {
		b.mux.Unlock()
		errC = make(chan error, 1)
		errC <- errors.ErrIsClosed
		close(errC)
		return errC
	}

	c := makeCall(ctx, fn)
	errC = c.errC

	// Append call to calls buffer
	b.calls = append(b.calls, c)

	// If length of calls equals or exceeds MaxBatchCalls, run the current calls
	if len(b.calls) >= b.m.opts.MaxBatchCalls {
		// Since we've matched or exceeded our MaxBatchCalls, detach and run the calls buffer
		cs := b.detachCalls()
		b.mux.Unlock()
		b.run(cs)
		return errC
	}

	if b.timer == nil {
		// Set func to run after MaxBatchDuration
		b.timer = time.AfterFunc(b.m.opts.MaxBatchDuration, b.Run)
	}

	b.mux.Unlock()
	return errC
}

// Run triggers the current set of calls to be ran
func (b *batcher[T]) Run() {
	b.mux.Lock()
	cs := b.detachCalls()
	b.mux.Unlock()

	if len(cs) > 0 {
		b.run(cs)
	}
}

// Close closes the batcher and notifies all pending calls with ErrIsClosed.
func (b *batcher[T]) Close() {
	b.mux.Lock()
	b.closed = true
	cs := b.detachCalls()
	b.mux.Unlock()

	cs.notifyAll(errors.ErrIsClosed)
}
