package agent

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	"google.golang.org/protobuf/proto"
)

type sendRequest struct {
	frame *gw.WorkerFrame
	done  chan error
}
type sender struct {
	ctx     context.Context
	s       Session
	queue   chan sendRequest
	failed  chan struct{}
	done    chan struct{}
	once    sync.Once
	timeout time.Duration
}

func newSender(ctx context.Context, s Session, timeout time.Duration) *sender {
	w := &sender{ctx: ctx, s: s, queue: make(chan sendRequest, 8), failed: make(chan struct{}), done: make(chan struct{}), timeout: timeout}
	go func() {
		defer close(w.done)
		for {
			select {
			case <-ctx.Done():
				return
			case r := <-w.queue:
				err := s.Send(r.frame)
				r.done <- err
				if err != nil {
					w.once.Do(func() { close(w.failed) })
					_ = s.Close()
					return
				}
			}
		}
	}()
	return w
}
func (w *sender) send(f *gw.WorkerFrame) error {
	if f == nil || proto.Size(f) > maxSendBytes {
		return errors.New("WORKER_AGENT_SEND_FRAME_INVALID")
	}
	r := sendRequest{proto.Clone(f).(*gw.WorkerFrame), make(chan error, 1)}
	t := time.NewTimer(w.timeout)
	defer t.Stop()
	select {
	case w.queue <- r:
	case <-w.ctx.Done():
		return w.ctx.Err()
	case <-w.failed:
		return errors.New("WORKER_AGENT_SEND_FAILED")
	case <-t.C:
		_ = w.s.Close()
		return errors.New("WORKER_AGENT_SEND_TIMEOUT")
	}
	select {
	case err := <-r.done:
		if err != nil {
			return errors.New("WORKER_AGENT_SEND_FAILED")
		}
		return nil
	case <-w.ctx.Done():
		return w.ctx.Err()
	case <-w.failed:
		return errors.New("WORKER_AGENT_SEND_FAILED")
	case <-t.C:
		_ = w.s.Close()
		return errors.New("WORKER_AGENT_SEND_TIMEOUT")
	}
}
func (w *sender) task(m *v2.WorkerTaskMessage) error {
	return w.send(&gw.WorkerFrame{Body: &gw.WorkerFrame_Task{Task: m}})
}
func (w *sender) close() {
	select {
	case <-w.done:
	case <-time.After(w.timeout):
	}
}
func nilLike(v any) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Chan, reflect.Map, reflect.Slice:
		return r.IsNil()
	}
	return false
}
