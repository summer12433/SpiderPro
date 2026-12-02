package agent

import (
	"context"
	"strings"
	"testing"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

func TestLiveCoalescerGracefullyMutesExcessWithoutError(t *testing.T) {
	var emitted [][]byte
	c := newLiveCoalescer(func(_ context.Context, _ v2.StreamKind, data []byte) error {
		emitted = append(emitted, append([]byte(nil), data...))
		return nil
	})
	c.flushBytes = 64
	c.maxBytes = 200
	c.maxChunks = 3

	ctx := context.Background()
	for i := 0; i < 20; i++ {
		if err := c.write(ctx, v2.StreamKind_STDOUT, []byte(strings.Repeat("a", 80)+"\n")); err != nil {
			t.Fatalf("unexpected error on excess write %d: %v", i, err)
		}
	}
	if err := c.flushAll(ctx); err != nil {
		t.Fatalf("flushAll failed: %v", err)
	}
	if !c.muted[v2.StreamKind_STDOUT] {
		t.Fatalf("expected stdout stream to be gracefully muted after quota")
	}
	joined := ""
	for _, b := range emitted {
		joined += string(b)
	}
	if !strings.Contains(joined, "[SpiderPro]") {
		t.Fatalf("expected truncation notice in emitted output, got %q", joined)
	}
	if uint64(len(emitted)) > c.maxChunks+1 {
		t.Fatalf("emitted too many chunks=%d want <= %d", len(emitted), c.maxChunks+1)
	}
}

func TestLiveCoalescerAdaptiveWindowAndUTF8SafeSplit(t *testing.T) {
	c := newLiveCoalescer(func(_ context.Context, _ v2.StreamKind, _ []byte) error { return nil })
	if c.maxChunks != maxLiveStreamRecords-4 || c.maxBytes != maxLiveStreamBytes-(128<<10) {
		t.Fatalf("unexpected production caps chunks=%d bytes=%d", c.maxChunks, c.maxBytes)
	}
	if got := c.currentWindowLocked(v2.StreamKind_STDOUT); got != c.flushWindow {
		t.Fatalf("initial window=%v want %v", got, c.flushWindow)
	}
	c.emittedChunks[v2.StreamKind_STDOUT] = c.steadyThreshold
	if got := c.currentWindowLocked(v2.StreamKind_STDOUT); got != c.steadyWindow {
		t.Fatalf("steady window=%v want %v", got, c.steadyWindow)
	}

	// Verify UTF-8 Chinese characters are never split across chunk boundaries.
	sample := []byte(strings.Repeat("航", 25)) // 75 bytes (3 bytes each)
	cut := utf8SafeSplitLen(sample, 10)       // byte 10 is middle of 4th rune
	if cut != 9 {
		t.Fatalf("utf8SafeSplitLen=%d want 9", cut)
	}
}
