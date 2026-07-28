// Package stitch joins multiline log records (e.g. stack traces) into a
// single record before downstream processing.
package stitch

import (
	"context"
	"regexp"
	"strings"
	"time"
)

// DefaultTimestampPattern matches a line starting with an ISO8601-like
// timestamp, treated as the start of a new record.
var DefaultTimestampPattern = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}`)

// Stitcher joins lines that don't start a new record (per pattern) onto the
// preceding record, so a stack trace or wrapped JSON body arrives downstream
// as one string instead of many.
type Stitcher struct {
	pattern   *regexp.Regexp
	idleFlush time.Duration
}

// New builds a Stitcher. pattern marks the start of a new record; a line not
// matching it is treated as a continuation of the current record. idleFlush
// is how long to wait for a continuation line before flushing the pending
// record anyway (so a record isn't held back indefinitely on a quiet log).
func New(pattern *regexp.Regexp, idleFlush time.Duration) *Stitcher {
	return &Stitcher{pattern: pattern, idleFlush: idleFlush}
}

// Run reads lines from in and writes stitched records to out. It returns
// when in is closed or ctx is cancelled, closing out in both cases.
func (s *Stitcher) Run(ctx context.Context, in <-chan string, out chan<- string) {
	defer close(out)

	var buf []string
	flush := func() {
		if len(buf) > 0 {
			out <- strings.Join(buf, "\n")
			buf = nil
		}
	}

	timer := time.NewTimer(s.idleFlush)
	if !timer.Stop() {
		<-timer.C
	}

	for {
		select {
		case <-ctx.Done():
			flush()
			return
		case line, ok := <-in:
			if !ok {
				flush()
				return
			}
			if s.pattern.MatchString(line) {
				flush()
			}
			buf = append(buf, line)
			timer.Reset(s.idleFlush)
		case <-timer.C:
			flush()
		}
	}
}
