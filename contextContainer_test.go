package mojura

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type noErrDoneContext struct {
	done chan struct{}
}

func (n *noErrDoneContext) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (n *noErrDoneContext) Done() <-chan struct{} {
	return n.done
}

func (n *noErrDoneContext) Err() error {
	return nil
}

func (n *noErrDoneContext) Value(any) any {
	return nil
}

func Test_ContextContainer_Lifecycle(t *testing.T) {
	t.Run("nil context", func(t *testing.T) {
		cc := newContextContainer(nil)
		defer cc.Close()

		if err := cc.isDone(); err != nil {
			t.Fatalf("isDone() = %v, want nil", err)
		}

		if err := cc.Err(); err != nil {
			t.Fatalf("Err() = %v, want nil", err)
		}

		select {
		case <-cc.Done():
			t.Fatal("Done() closed unexpectedly")
		default:
		}
	})

	t.Run("active then cancelled context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cc := newContextContainer(ctx)
		defer cc.Close()

		if err := cc.isDone(); err != nil {
			t.Fatalf("isDone() = %v, want nil", err)
		}

		cancel()

		select {
		case <-cc.Done():
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for Done()")
		}

		if !errors.Is(cc.Err(), context.Canceled) {
			t.Fatalf("Err() = %v, want context.Canceled", cc.Err())
		}

		if !errors.Is(cc.isDone(), context.Canceled) {
			t.Fatalf("isDone() = %v, want context.Canceled", cc.isDone())
		}
	})

	t.Run("done channel closed without context error", func(t *testing.T) {
		done := make(chan struct{})
		close(done)
		cc := newContextContainer(&noErrDoneContext{done: done})
		defer cc.Close()

		if !errors.Is(cc.isDone(), ErrContextCancelled) {
			t.Fatalf("isDone() = %v, want ErrContextCancelled", cc.isDone())
		}
	})
}

func Test_ContextContainer_UpdateAndCancelCurrent(t *testing.T) {
	ctx1, cancel1 := context.WithCancel(context.Background())
	cc := newContextContainer(ctx1)

	ctx2, cancel2 := context.WithCancel(context.Background())
	if !cc.update(ctx2) {
		t.Fatal("update(ctx2) = false, want true")
	}

	// Cancelling the replaced context must not close cc.Done() or set cc.Err().
	cancel1()
	time.Sleep(15 * time.Millisecond)

	select {
	case <-cc.Done():
		t.Fatal("Done() closed when superseded context was cancelled")
	default:
	}

	if err := cc.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}

	// Updating to nil cancels the active waiter cleanly.
	if !cc.update(nil) {
		t.Fatal("update(nil) = false, want true")
	}

	cancel2()
	time.Sleep(15 * time.Millisecond)

	select {
	case <-cc.Done():
		t.Fatal("Done() closed after update(nil)")
	default:
	}

	// Direct cancelCurrent when cancel is already nil must be a no-op.
	cc.cancelCurrent()
	cc.Close()

	// Subsequent update after Close must return false.
	if cc.update(context.Background()) {
		t.Fatal("update() after Close() = true, want false")
	}
}

func Test_ContextContainer_CloseIdempotentAndConcurrent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cc := newContextContainer(ctx)

	const workers = 16
	var wg sync.WaitGroup
	wg.Add(workers * 2)

	for range workers {
		go func() {
			defer wg.Done()
			for range 25 {
				uCtx, uCancel := context.WithCancel(context.Background())
				cc.update(uCtx)
				_ = cc.isDone()
				_ = cc.Err()
				<-func() chan struct{} {
					ch := make(chan struct{})
					close(ch)
					return ch
				}()
				uCancel()
			}
		}()

		go func() {
			defer wg.Done()
			cc.Close()
			<-cc.Done()
		}()
	}

	wg.Wait()
	cc.Close()

	select {
	case <-cc.Done():
	default:
		t.Fatal("Done() not closed after Close()")
	}
}
