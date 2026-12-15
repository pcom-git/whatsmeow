package whatsmeow

import (
	"context"
	"sync"
	"sync/atomic"

	"go.mau.fi/whatsmeow/types/events"
)

type historySyncWindow struct {
	ctx   context.Context
	slots chan struct{}
	// The single notification loop publishes a batch only during dispatch.
	mu    sync.Mutex
	event *events.HistorySync
	batch *historySyncBatch
}

type historySyncBatch struct {
	window *historySyncWindow
	refs   atomic.Int32
}

// SetHistorySyncWindow bounds automatic downloads for the lifetime of a client.
// Configure it once before connecting. Cancel ctx when retiring the client.
// Manual downloads are unaffected.
func (cli *Client) SetHistorySyncWindow(ctx context.Context, limit int) {
	if limit > 0 {
		cli.historySyncWindow.CompareAndSwap(nil, &historySyncWindow{
			ctx: ctx, slots: make(chan struct{}, limit),
		})
	}
}

func (cli *Client) historySyncDone() <-chan struct{} {
	if w := cli.historySyncWindow.Load(); w != nil {
		return w.ctx.Done()
	}
	return nil
}

func (w *historySyncWindow) acquire(ctx context.Context) *historySyncBatch {
	select {
	case <-ctx.Done():
		return nil
	case <-w.ctx.Done():
		return nil
	case w.slots <- struct{}{}:
	}
	if w.ctx.Err() != nil || ctx.Err() != nil {
		<-w.slots
		return nil
	}
	b := &historySyncBatch{window: w}
	b.refs.Store(1)
	return b
}

func (w *historySyncWindow) dispatch(cli *Client, event *events.HistorySync, batch *historySyncBatch) {
	w.mu.Lock()
	w.event, w.batch = event, batch
	w.mu.Unlock()
	defer func() {
		w.mu.Lock()
		w.event, w.batch = nil, nil
		w.mu.Unlock()
	}()
	cli.dispatchEvent(event)
}

// RetainHistorySync lets a synchronous event handler hand the batch to a worker.
// The caller must invoke the returned function, if non-nil, when the worker
// finishes or if submission fails. Waiting only occurs before the next download.
func (cli *Client) RetainHistorySync(evt *events.HistorySync) func() {
	w := cli.historySyncWindow.Load()
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.batch == nil || w.event != evt {
		return nil
	}
	w.batch.refs.Add(1)
	// When the client stops a queued job may never reach a worker.
	release := sync.OnceFunc(w.batch.release)
	stop := context.AfterFunc(w.ctx, release)
	return func() {
		stop()
		release()
	}
}

func (b *historySyncBatch) release() {
	if b.refs.Add(-1) == 0 {
		<-b.window.slots
	}
}
