package agent

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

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
	if c.flushWindow != 400*time.Millisecond || c.steadyWindow != time.Second {
		t.Fatalf("unexpected default windows flush=%v steady=%v", c.flushWindow, c.steadyWindow)
	}
}

func TestLiveCoalescerSlowProcessHelper(t *testing.T) {
	if os.Getenv("CRAWLER_SLOW_LIVE_HELPER") != "1" {
		return
	}
	releaseFile := os.Getenv("CRAWLER_SLOW_LIVE_RELEASE")
	_, _ = os.Stdout.WriteString("boot\n")
	time.Sleep(40 * time.Millisecond)
	_, _ = os.Stdout.WriteString("short-live-line\n")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(releaseFile); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	os.Exit(0)
}

func TestLiveCoalescerFlushesShortLineFromSleepingProcessUnderOneSecond(t *testing.T) {
	dir := t.TempDir()
	releaseFile := dir + string(os.PathSeparator) + "release"
	o := testOffer()
	updateTask(t, o, func(d map[string]any) {
		d["timeout_sec"] = 8
		d["entrypoint"] = map[string]any{
			"mode":    "argv",
			"argv":    []string{os.Args[0], "-test.run=^TestLiveCoalescerSlowProcessHelper$"},
			"workdir": dir,
		}
		d["env"] = map[string]string{
			"CRAWLER_SLOW_LIVE_HELPER":  "1",
			"CRAWLER_SLOW_LIVE_RELEASE": releaseFile,
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	var mu sync.Mutex
	var firstAt, secondAt time.Time
	var collected string
	sawSecond := make(chan struct{}, 1)

	res, err := (JSONProcessHandler{}).HandleStreaming(ctx, o, func() error { return nil }, func(_ context.Context, kind v2.StreamKind, data []byte) error {
		if kind != v2.StreamKind_STDOUT {
			return nil
		}
		mu.Lock()
		now := time.Now()
		collected += string(data)
		if firstAt.IsZero() && strings.Contains(collected, "boot\n") {
			firstAt = now
		}
		if secondAt.IsZero() && strings.Contains(collected, "short-live-line\n") {
			secondAt = now
			select {
			case sawSecond <- struct{}{}:
			default:
			}
			_ = os.WriteFile(releaseFile, []byte("done"), 0600)
		}
		mu.Unlock()
		return nil
	})
	if err != nil || res.Status != v2.TerminalStatus_SUCCEEDED {
		t.Fatalf("HandleStreaming status=%v err=%v", res.Status, err)
	}
	select {
	case <-sawSecond:
	default:
		t.Fatalf("short line was never observed while process was sleeping; collected=%q", collected)
	}
	delta := secondAt.Sub(firstAt)
	if delta >= time.Second {
		t.Fatalf("short line took %v after first chunk (want < 1s without waiting for process exit)", delta)
	}
}

func TestLiveCoalescerHoldsBackSplitUTF8AcrossSmallWrites(t *testing.T) {
	var emitted [][]byte
	c := newLiveCoalescer(func(_ context.Context, _ v2.StreamKind, data []byte) error {
		emitted = append(emitted, append([]byte(nil), data...))
		return nil
	})
	c.flushWindow = 10 * time.Millisecond
	ctx := context.Background()

	// "航" = E8 88 AA (3 bytes); "🚀" = F0 9F 9A 80 (4 bytes).
	// Write 1 (< 64 KiB): complete Chinese prefix + first 2 bytes of "航".
	w1 := append([]byte("日志前缀:"), 0xe8, 0x88)
	if err := c.write(ctx, v2.StreamKind_STDOUT, w1); err != nil {
		t.Fatalf("write 1 failed: %v", err)
	}
	if len(emitted) != 1 || string(emitted[0]) != "日志前缀:" {
		t.Fatalf("chunk 0=%q (len=%d) want %q", emitted, len(emitted), "日志前缀:")
	}

	// Write 2 (< 64 KiB): final byte of "航" + middle text + first 3 bytes of "🚀".
	time.Sleep(15 * time.Millisecond)
	w2 := append([]byte{0xaa}, []byte("-中间-")...)
	w2 = append(w2, 0xf0, 0x9f, 0x9a)
	if err := c.write(ctx, v2.StreamKind_STDOUT, w2); err != nil {
		t.Fatalf("write 2 failed: %v", err)
	}
	if len(emitted) != 2 || string(emitted[1]) != "航-中间-" {
		t.Fatalf("chunk 1=%q (len=%d) want %q", emitted, len(emitted), "航-中间-")
	}

	// Write 3: final byte of "🚀" + newline.
	time.Sleep(15 * time.Millisecond)
	if err := c.write(ctx, v2.StreamKind_STDOUT, []byte{0x80, '\n'}); err != nil {
		t.Fatalf("write 3 failed: %v", err)
	}
	if len(emitted) != 3 || string(emitted[2]) != "🚀\n" {
		t.Fatalf("chunk 2=%q (len=%d) want %q", emitted, len(emitted), "🚀\n")
	}

	for i, chunk := range emitted {
		if !utf8.Valid(chunk) {
			t.Fatalf("chunk %d is invalid UTF-8: %x", i, chunk)
		}
	}

	// Trailing incomplete bytes at EOF must still be emitted cleanly by flushAll.
	if err := c.write(ctx, v2.StreamKind_STDOUT, []byte{0xe8, 0x88}); err != nil {
		t.Fatalf("write trailing failed: %v", err)
	}
	if err := c.flushDue(ctx); err != nil {
		t.Fatalf("flushDue failed: %v", err)
	}
	if len(emitted) != 3 {
		t.Fatalf("non-final flush emitted bare incomplete UTF-8 bytes: count=%d", len(emitted))
	}
	if err := c.flushAll(ctx); err != nil {
		t.Fatalf("flushAll failed: %v", err)
	}
	if len(emitted) != 4 || string(emitted[3]) != "\xe8\x88" {
		t.Fatalf("final flushAll did not drain remaining bytes: emitted=%x", emitted)
	}
}
