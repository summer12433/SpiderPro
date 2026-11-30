package daemon

import (
	"context"
	"sync"
	"time"

	"crawler-platform/contracts/gateway/identity"
)

// refresher is the existing explicit PG snapshot API. The loop does not
// invent a second registry or write pins on a failed commit.
type refresher interface {
	RefreshAuthenticator(context.Context, *identity.Authenticator) error
}

// RefreshLoop owns only scheduling. Tick is synchronous and testable; Start
// is opt-in and never dials Redis or PostgreSQL by itself.
type RefreshLoop struct {
	backend  refresher
	auth     *identity.Authenticator
	interval time.Duration
	limit    int
	now      func() time.Time
	mu       sync.Mutex
	running  bool
	failures int
	closed   bool
	lastErr  error
	cancel   context.CancelFunc
	done     chan struct{}
}

func NewRefreshLoop(backend refresher, auth *identity.Authenticator, interval time.Duration, limit int, now func() time.Time) (*RefreshLoop, error) {
	if backend == nil || auth == nil || interval < minRefreshInterval || interval > maxRefreshInterval || limit < 1 || limit > 100 {
		return nil, fail("GATEWAY_DAEMON_REFRESH_CONFIG_INVALID")
	}
	if now == nil {
		now = time.Now
	}
	return &RefreshLoop{backend: backend, auth: auth, interval: interval, limit: limit, now: now}, nil
}

// Tick refreshes once. Errors below the configured limit stay retryable.
// Reaching the limit returns GATEWAY_DAEMON_REFRESH_FAIL_CLOSED and does not
// clear the previous authenticator snapshot; that preservation is owned by
// Backend.RefreshAuthenticator.
func (l *RefreshLoop) Tick(ctx context.Context) error {
	if l == nil || l.backend == nil || l.auth == nil {
		return fail("GATEWAY_DAEMON_REFRESH_CONFIG_INVALID")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return fail("GATEWAY_DAEMON_REFRESH_FAIL_CLOSED")
	}
	l.mu.Unlock()
	err := l.backend.RefreshAuthenticator(ctx, l.auth)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lastErr = err
	if err != nil {
		l.failures++
		if l.failures >= l.limit {
			l.closed = true
			return fail("GATEWAY_DAEMON_REFRESH_FAIL_CLOSED")
		}
		return err
	}
	l.failures = 0
	return nil
}

func (l *RefreshLoop) Failures() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.failures
}

func (l *RefreshLoop) Closed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// Done is closed after the background loop exits. A closed loop with Closed
// true is fail-closed; a loop stopped by context cancellation is not.
func (l *RefreshLoop) Done() <-chan struct{} {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.done
}

func (l *RefreshLoop) Start(ctx context.Context) error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return fail("GATEWAY_DAEMON_REFRESH_FAIL_CLOSED")
	}
	if l.running {
		l.mu.Unlock()
		return fail("GATEWAY_DAEMON_REFRESH_ALREADY_RUNNING")
	}
	runCtx, cancel := context.WithCancel(ctx)
	l.cancel = cancel
	l.done = make(chan struct{})
	l.running = true
	l.mu.Unlock()
	go func() {
		defer close(l.done)
		defer func() {
			l.mu.Lock()
			l.running = false
			l.mu.Unlock()
		}()
		timer := time.NewTimer(l.interval)
		defer timer.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-timer.C:
				if err := l.Tick(runCtx); err != nil && l.Closed() {
					return
				}
				timer.Reset(l.interval)
			}
		}
	}()
	return nil
}

func (l *RefreshLoop) Stop() {
	if l == nil {
		return
	}
	l.mu.Lock()
	cancel := l.cancel
	done := l.done
	l.running = false
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}
