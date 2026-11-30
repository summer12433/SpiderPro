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
	if len(emitted) > c.maxChunks+1 {
		t.Fatalf("emitted too many chunks=%d want <= %d", len(emitted), c.maxChunks+1)
	}
}
