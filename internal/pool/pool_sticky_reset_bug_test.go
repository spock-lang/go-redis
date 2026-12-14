package pool

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type trackingParentPool struct {
	Pooler
	mu       sync.Mutex
	putCount int
	remCount int
	getCount atomic.Int32
}

func (p *trackingParentPool) Get(ctx context.Context) (*Conn, error) {
	p.getCount.Add(1)
	c1, c2 := net.Pipe()
	_ = c2.Close()
	return NewConn(c1), nil
}

func (p *trackingParentPool) Put(ctx context.Context, cn *Conn) {
	p.mu.Lock()
	p.putCount++
	p.mu.Unlock()
	_ = cn.Close()
}

func (p *trackingParentPool) Remove(ctx context.Context, cn *Conn, reason error) {
	p.mu.Lock()
	p.remCount++
	p.mu.Unlock()
	_ = cn.Close()
}

func (p *trackingParentPool) RemoveWithoutTurn(ctx context.Context, cn *Conn, reason error) {
	p.Remove(ctx, cn, reason)
}

// TestStickyConnPoolRemoveNilReasonAndResetRace verifies two bugs in StickyConnPool:
//  1. Remove(ctx, cn, nil) must still mark the sticky pool bad so subsequent Get
//     returns BadConnError, Reset discards cn, and Close removes cn from the
//     parent pool instead of returning it via Put.
//  2. Reset must not clear _badConnError before transitioning state out of
//     stateInited, which otherwise lets a concurrent Get block forever on p.ch
//     after state flips to stateDefault.
func TestStickyConnPoolRemoveNilReasonAndResetRace(t *testing.T) {
	t.Run("remove-with-nil-reason", func(t *testing.T) {
		ctx := context.Background()
		parent := &trackingParentPool{}
		sp := NewStickyConnPool(parent)

		cn, err := sp.Get(ctx)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		// Removing with nil reason must still mark the connection bad.
		sp.Remove(ctx, cn, nil)

		if !sp.Bad() {
			t.Fatalf("Bad() = false after Remove(ctx, cn, nil), want true")
		}
		if _, err := sp.Get(ctx); err == nil {
			t.Fatalf("Get() succeeded after Remove(ctx, cn, nil), want BadConnError")
		}
		if err := sp.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		parent.mu.Lock()
		puts, rems := parent.putCount, parent.remCount
		parent.mu.Unlock()
		if puts != 0 || rems != 1 {
			t.Fatalf("parent pool saw puts=%d removes=%d, want puts=0 removes=1", puts, rems)
		}
	})

	t.Run("reset-concurrent-get-no-deadlock", func(t *testing.T) {
		parent := &trackingParentPool{}
		sp := NewStickyConnPool(parent)
		defer sp.Close()

		badErr := errors.New("broken conn")
		for i := 0; i < 500; i++ {
			ctx := context.Background()
			cn, err := sp.Get(ctx)
			if err != nil {
				t.Fatalf("iter %d initial Get: %v", i, err)
			}
			sp.Remove(ctx, cn, badErr)

			var wg sync.WaitGroup
			wg.Add(1)
			getErrCh := make(chan error, 1)
			go func() {
				defer wg.Done()
				gctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				gcn, gerr := sp.Get(gctx)
				if gerr == nil {
					sp.Put(context.Background(), gcn)
				}
				getErrCh <- gerr
			}()

			if err := sp.Reset(ctx); err != nil {
				t.Fatalf("iter %d Reset: %v", i, err)
			}
			wg.Wait()

			gerr := <-getErrCh
			if errors.Is(gerr, context.DeadlineExceeded) {
				t.Fatalf("iter %d: concurrent Get deadlocked on p.ch during Reset!", i)
			}
			// Drain to clean stateDefault for next iteration if Get re-initialized the pool.
			if gerr == nil {
				cn2, err := sp.Get(ctx)
				if err != nil {
					t.Fatalf("iter %d cleanup Get: %v", i, err)
				}
				sp.Remove(ctx, cn2, badErr)
				if err := sp.Reset(ctx); err != nil {
					t.Fatalf("iter %d cleanup Reset: %v", i, err)
				}
			}
		}
	})
}
