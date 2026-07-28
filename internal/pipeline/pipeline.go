// Package pipeline wires one log source through the processing stages:
// multiline stitching, a drop-oldest ring buffer for backpressure, then
// Drain clustering. Each source gets its own Pipeline, since a shared
// Drain instance across services corrupts templates.
package pipeline

import (
	"context"
	"time"

	"github.com/shivam-sbh/focal-log/internal/drain"
	"github.com/shivam-sbh/focal-log/internal/ringbuffer"
	"github.com/shivam-sbh/focal-log/internal/stitch"
)

// Update reports a record that was clustered, along with the current state
// of the cluster it landed in.
type Update struct {
	Source    string
	Record    string
	ClusterID int
	Template  string
	Count     int
	First     time.Time
	Last      time.Time
	Dropped   uint64
}

type Options struct {
	Threshold  float64
	BufferSize int
	IdleFlush  time.Duration
}

type Pipeline struct {
	source string
	opts   Options
}

func New(source string, opts Options) *Pipeline {
	return &Pipeline{source: source, opts: opts}
}

// Run consumes lines until the channel closes or ctx is cancelled, sending
// an Update per stitched record on out. It does not close out, since
// callers typically fan several pipelines into one channel.
func (p *Pipeline) Run(ctx context.Context, lines <-chan string, out chan<- Update) {
	records := make(chan string)
	rb := ringbuffer.New(p.opts.BufferSize)

	s := stitch.New(stitch.DefaultTimestampPattern, p.opts.IdleFlush)
	go s.Run(ctx, lines, records)

	go func() {
		for record := range records {
			rb.Push(record)
		}
		rb.Close()
	}()

	d := drain.New(p.opts.Threshold)
	for {
		record, ok := rb.Pop()
		if !ok {
			return
		}
		c := d.Add(record, time.Now())
		update := Update{
			Source:    p.source,
			Record:    record,
			ClusterID: c.ID,
			Template:  c.Template(),
			Count:     c.Count,
			First:     c.First,
			Last:      c.Last,
			Dropped:   rb.Dropped(),
		}
		select {
		case out <- update:
		case <-ctx.Done():
			return
		}
	}
}
