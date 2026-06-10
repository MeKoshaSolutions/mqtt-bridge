package bridge

import (
	"fmt"
	"sync"
	"time"
)

const defaultDedupWindow = 5 * time.Minute

// messageDedup tracks recently processed sequence numbers to suppress QoS1 duplicates.
type messageDedup struct {
	mu     sync.Mutex
	seen   map[string]map[uint64]time.Time
	window time.Duration
}

func newMessageDedup(window time.Duration) *messageDedup {
	if window <= 0 {
		window = defaultDedupWindow
	}
	return &messageDedup{
		seen:   make(map[string]map[uint64]time.Time),
		window: window,
	}
}

func dedupKey(sessionID, method, streamID string) string {
	if streamID != "" {
		return fmt.Sprintf("%s:%s:%s", sessionID, method, streamID)
	}
	return fmt.Sprintf("%s:%s", sessionID, method)
}

// mark records a processed sequence number. Returns true if this is a duplicate.
func (d *messageDedup) mark(key string, seq uint64) bool {
	if d == nil || seq == 0 {
		return false
	}

	now := time.Now()

	d.mu.Lock()
	defer d.mu.Unlock()

	d.cleanupLocked(now)

	seqMap, exists := d.seen[key]
	if !exists {
		seqMap = make(map[uint64]time.Time)
		d.seen[key] = seqMap
	}

	if _, dup := seqMap[seq]; dup {
		return true
	}

	seqMap[seq] = now
	return false
}

func (d *messageDedup) cleanupLocked(now time.Time) {
	for key, seqMap := range d.seen {
		for seq, ts := range seqMap {
			if now.Sub(ts) > d.window {
				delete(seqMap, seq)
			}
		}
		if len(seqMap) == 0 {
			delete(d.seen, key)
		}
	}
}
