// Package ringbuffer provides a fixed-size, drop-oldest buffer that sits
// between a fast producer (log tailer) and a slower consumer (clustering
// pipeline), so a burst of logs can't block ingestion or grow memory
// unbounded. When full, the oldest buffered item is overwritten and the
// drop count is incremented rather than the item being silently lost from
// view.
package ringbuffer

import (
	"sync"
	"sync/atomic"
)

type RingBuffer struct {
	mu       sync.Mutex
	notEmpty *sync.Cond
	buf      []string
	head     int
	count    int
	closed   bool
	dropped  uint64
}

// New creates a RingBuffer holding at most size items.
func New(size int) *RingBuffer {
	if size <= 0 {
		panic("ringbuffer: size must be positive")
	}
	rb := &RingBuffer{buf: make([]string, size)}
	rb.notEmpty = sync.NewCond(&rb.mu)
	return rb
}

// Push adds an item. If the buffer is full, the oldest item is dropped to
// make room and the dropped counter is incremented.
func (rb *RingBuffer) Push(item string) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if rb.closed {
		return
	}

	size := len(rb.buf)
	if rb.count == size {
		rb.buf[rb.head] = item
		rb.head = (rb.head + 1) % size
		atomic.AddUint64(&rb.dropped, 1)
	} else {
		idx := (rb.head + rb.count) % size
		rb.buf[idx] = item
		rb.count++
	}
	rb.notEmpty.Signal()
}

// Pop blocks until an item is available or the buffer is closed and drained,
// in which case ok is false.
func (rb *RingBuffer) Pop() (item string, ok bool) {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	for rb.count == 0 && !rb.closed {
		rb.notEmpty.Wait()
	}
	if rb.count == 0 {
		return "", false
	}
	item = rb.buf[rb.head]
	rb.head = (rb.head + 1) % len(rb.buf)
	rb.count--
	return item, true
}

// Close signals that no more items will be pushed; blocked and future Pop
// calls return ok=false once the buffer drains.
func (rb *RingBuffer) Close() {
	rb.mu.Lock()
	defer rb.mu.Unlock()
	rb.closed = true
	rb.notEmpty.Broadcast()
}

// Dropped returns the number of items dropped so far due to a full buffer.
func (rb *RingBuffer) Dropped() uint64 {
	return atomic.LoadUint64(&rb.dropped)
}
