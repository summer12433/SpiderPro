package interactive

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	workerexec "crawler-platform/contracts/worker/exec"
)

func TestRunnerContinuesAcceptingOnRoutinePerConnectionErrors(t *testing.T) {
	for _, maxRuns := range []int{1, 2} {
		maxRuns := maxRuns
		name := "serial"
		if maxRuns > 1 {
			name = "parallel"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var attempts atomic.Int32
			reachedAfterErrors := make(chan struct{}, 1)
			r := &Runner{
				cfg: RunnerConfig{
					AllowedCallerSIDs: []string{"S-1-5-18"},
					MaxConcurrentRuns: maxRuns,
					Listen: func(listenCtx context.Context) (transportConn, CallerIdentity, error) {
						n := attempts.Add(1)
						switch n {
						case 1:
							return nil, CallerIdentity{}, ErrCallerDenied
						case 2:
							return nil, CallerIdentity{}, ErrRemoteClient
						case 3:
							return nil, CallerIdentity{}, errors.New("RUNNER_CONNECT_FAILED: client closed")
						case 4:
							return nil, CallerIdentity{}, errors.New("RUNNER_PROCESS_OPEN_FAILED: process exited")
						case 5:
							select {
							case reachedAfterErrors <- struct{}{}:
							default:
							}
							cancel()
							return nil, CallerIdentity{}, context.Canceled
						default:
							<-listenCtx.Done()
							return nil, CallerIdentity{}, listenCtx.Err()
						}
					},
				},
				current: SessionInfo{SessionID: 2, State: SessionActive, Interactive: true},
			}
			done := make(chan error, 1)
			go func() { done <- r.Run(ctx) }()

			select {
			case <-reachedAfterErrors:
			case <-time.After(3 * time.Second):
				t.Fatalf("runner exited prematurely on per-connection error (attempts=%d)", attempts.Load())
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("runner returned %v, want context.Canceled", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("runner did not stop after cancel")
			}
		})
	}
}

func TestClientPreStartCancelSetsCanceledFlag(t *testing.T) {
	t.Run("before_dial", func(t *testing.T) {
		c, err := NewClient(ClientConfig{
			PipeName:          `\\.\pipe\crawler-cancel-prestart`,
			ExpectedRunnerSID: "S-1-5-18",
			Dial: func(context.Context) (transportConn, uint32, error) {
				t.Error("Dial should not be called with canceled ctx")
				return nil, 0, errors.New("unexpected dial")
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		r, err := c.Run(ctx, workerexec.Request{})
		if !errors.Is(err, workerexec.ErrCanceled) || !r.Canceled {
			t.Fatalf("err=%v result=%+v want ErrCanceled with Canceled=true", err, r)
		}
	})

	t.Run("during_handshake", func(t *testing.T) {
		serverConn, clientConn := net.Pipe()
		defer serverConn.Close()
		defer clientConn.Close()
		helloReceived := make(chan struct{}, 1)
		go func() {
			_, _, _ = ReadFrame(serverConn)
			helloReceived <- struct{}{}
			// Intentionally hold without sending Ready until client cancels.
			_, _ = serverConn.Read(make([]byte, 1))
		}()
		c, err := NewClient(ClientConfig{
			PipeName:          `\\.\pipe\crawler-cancel-handshake`,
			ExpectedRunnerSID: "S-1-5-18",
			HandshakeTimeout:  5 * time.Second,
			Dial:              func(context.Context) (transportConn, uint32, error) { return clientConn, 0, nil },
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-helloReceived
			cancel()
		}()
		r, err := c.Run(ctx, workerexec.Request{})
		if !errors.Is(err, workerexec.ErrCanceled) || !r.Canceled {
			t.Fatalf("err=%v result=%+v want ErrCanceled with Canceled=true", err, r)
		}
	})
}
