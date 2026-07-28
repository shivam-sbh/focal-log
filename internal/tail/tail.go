// Package tail follows a log file, emitting newly appended lines.
package tail

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"time"
)

const pollInterval = 200 * time.Millisecond

// Follow tails path starting from the end of the file, sending each new
// complete line on lines. It blocks until ctx is cancelled, at which point
// it closes lines and returns.
func Follow(ctx context.Context, path string, lines chan<- string) error {
	defer close(lines)

	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("tail: open %s: %w", path, err)
	}
	defer f.Close()

	offset, err := f.Seek(0, os.SEEK_END)
	if err != nil {
		return fmt.Errorf("tail: seek %s: %w", path, err)
	}

	reader := bufio.NewReader(f)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			info, err := os.Stat(path)
			if err != nil {
				continue
			}
			if info.Size() < offset {
				// File truncated/rotated: reopen from start.
				if _, err := f.Seek(0, os.SEEK_SET); err != nil {
					continue
				}
				reader.Reset(f)
				offset = 0
			}

			for {
				line, err := reader.ReadString('\n')
				if len(line) > 0 && line[len(line)-1] == '\n' {
					offset += int64(len(line))
					line = line[:len(line)-1]
					select {
					case lines <- line:
					case <-ctx.Done():
						return nil
					}
				}
				if err != nil {
					break
				}
			}
		}
	}
}
