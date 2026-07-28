// Package drain implements a simplified version of the Drain log template
// mining algorithm: it clusters log lines into templates by token-position
// similarity, so a firehose of similar lines ("user 123 logged in", "user
// 456 logged in") collapses into one template ("user <*> logged in") with
// an occurrence count instead of drowning the reader in near-duplicates.
package drain

import (
	"strings"
	"time"
)

const Wildcard = "<*>"

// Cluster is a group of log lines that share a template. Count, First and
// Last double as the dedup view: instead of a separate dedup stage, the
// cluster already carries how many times its template has fired and when.
type Cluster struct {
	ID     int
	Tokens []string // template: literal tokens, or Wildcard where positions vary
	Count  int
	First  time.Time
	Last   time.Time
}

func (c *Cluster) Template() string {
	return strings.Join(c.Tokens, " ")
}

// Drain clusters log lines for a single source. Mixing lines from different
// services into one Drain instance corrupts templates, so callers should
// keep one instance per source.
type Drain struct {
	threshold float64
	buckets   map[int][]*Cluster
	nextID    int
}

// New creates a Drain instance. threshold is the minimum fraction of
// matching tokens (0-1) for a line to join an existing cluster rather than
// start a new one.
func New(threshold float64) *Drain {
	return &Drain{threshold: threshold, buckets: make(map[int][]*Cluster)}
}

// Add clusters line, creating a new cluster or updating an existing one's
// template and stats, and returns the resulting cluster.
func (d *Drain) Add(line string, at time.Time) *Cluster {
	tokens := mask(strings.Fields(line))
	if len(tokens) == 0 {
		tokens = []string{""}
	}

	bucket := d.buckets[len(tokens)]
	best, bestScore := bestMatch(bucket, tokens)

	if best != nil && bestScore >= d.threshold {
		for i, tok := range tokens {
			if best.Tokens[i] != tok {
				best.Tokens[i] = Wildcard
			}
		}
		best.Count++
		best.Last = at
		return best
	}

	c := &Cluster{ID: d.nextID, Tokens: tokens, Count: 1, First: at, Last: at}
	d.nextID++
	d.buckets[len(tokens)] = append(bucket, c)
	return c
}

// Clusters returns all clusters seen so far, in no particular order.
func (d *Drain) Clusters() []*Cluster {
	var all []*Cluster
	for _, bucket := range d.buckets {
		all = append(all, bucket...)
	}
	return all
}

func bestMatch(bucket []*Cluster, tokens []string) (*Cluster, float64) {
	var best *Cluster
	var bestScore float64
	for _, c := range bucket {
		score := similarity(c.Tokens, tokens)
		if score > bestScore {
			best, bestScore = c, score
		}
	}
	return best, bestScore
}

func similarity(template, tokens []string) float64 {
	matches := 0
	for i, tok := range tokens {
		if template[i] == tok || template[i] == Wildcard {
			matches++
		}
	}
	return float64(matches) / float64(len(tokens))
}

// mask replaces any token containing a digit with a wildcard, so IDs,
// counts and timestamps don't fragment clusters that are otherwise
// identical.
func mask(tokens []string) []string {
	out := make([]string, len(tokens))
	for i, tok := range tokens {
		if strings.ContainsAny(tok, "0123456789") {
			out[i] = Wildcard
		} else {
			out[i] = tok
		}
	}
	return out
}
