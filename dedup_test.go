package bridge

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestMessageDedup(t *testing.T) {
	d := newMessageDedup(1 * time.Minute)

	key := dedupKey("session-1", "Echo", "")
	assert.False(t, d.mark(key, 1))
	assert.True(t, d.mark(key, 1))
	assert.False(t, d.mark(key, 2))
}

func TestMessageDedupStreamKey(t *testing.T) {
	d := newMessageDedup(1 * time.Minute)

	unaryKey := dedupKey("session-1", "EchoBidiStream", "")
	streamKey := dedupKey("session-1", "EchoBidiStream", "stream-abc")

	assert.False(t, d.mark(unaryKey, 5))
	assert.False(t, d.mark(streamKey, 5))
	assert.True(t, d.mark(streamKey, 5))
	assert.True(t, d.mark(unaryKey, 5))
}

func TestMessageDedupIgnoresZeroSequence(t *testing.T) {
	d := newMessageDedup(1 * time.Minute)
	key := dedupKey("session-1", "Echo", "")

	assert.False(t, d.mark(key, 0))
	assert.False(t, d.mark(key, 0))
}
