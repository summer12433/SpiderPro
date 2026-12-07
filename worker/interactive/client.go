package interactive

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	workerexec "crawler-platform/contracts/worker/exec"
)

type ClientConfig struct {
	PipeName, ExpectedRunnerSID                         string
	ConnectTimeout, HandshakeTimeout, CancelWaitTimeout time.Duration
	Dial                                                func(context.Context) (transportConn, uint32, error)
}
type Client struct {
	cfg ClientConfig
	ids atomic.Uint64
}

func NewClient(cfg ClientConfig) (*Client, error) {
	if err := validateClientPipeName(cfg.PipeName); err != nil {
		return nil, err
	}
	if !looksLikeSID(cfg.ExpectedRunnerSID) {
		return nil, ErrCallerDenied
	}
	for _, d := range []time.Duration{cfg.ConnectTimeout, cfg.HandshakeTimeout, cfg.CancelWaitTimeout} {
		if d < 0 || d > time.Minute {
			return nil, ErrProtocol
		}
	}
	if cfg.Dial == nil {
		cfg.Dial = dialFuncFor(cfg)
	}
	return &Client{cfg: cfg}, nil
}
func validateClientPipeName(name string) error {
	if !strings.HasPrefix(name, `\\.\pipe\crawler-`) || len(name) > 256 || strings.ContainsAny(strings.TrimPrefix(name, `\\.\pipe\`), "\\\x00\r\n") {
		return ErrRemoteClient
	}
	return nil
}
func (c *Client) Run(ctx context.Context, req workerexec.Request) (workerexec.Result, error) {
	result := workerexec.Result{Outcome: workerexec.OutcomeNotStarted}
	if ctx == nil {
		return result, ErrProtocol
	}
	if ctx.Err() != nil {
		result.Canceled = true
		return result, workerexec.ErrCanceled
	}
	dial, stop := context.WithTimeout(ctx, positive(c.cfg.ConnectTimeout, 5*time.Second))
	conn, pid, err := c.cfg.Dial(dial)
	stop()
	if err != nil {
		if ctx.Err() != nil {
			result.Canceled = true
			return result, workerexec.ErrCanceled
		}
		return result, err
	}
	defer conn.Close()
	readCtx, cancelRead := context.WithCancel(context.Background())
	defer cancelRead()
	events := readRunnerEvents(readCtx, conn)
	var writeMu sync.Mutex
	send := func(kind string, body any) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return writeFrame(conn, kind, body)
	}
	nonce, err := newNonce()
	if err != nil {
		return result, err
	}
	handshakeDone := make(chan struct{})
	handshakeTimer := time.AfterFunc(positive(c.cfg.HandshakeTimeout, 5*time.Second), func() { _ = conn.Close() })
	defer handshakeTimer.Stop()
	go func() {
		select {
		case <-ctx.Done():
			_ = conn.Close()
		case <-handshakeDone:
		}
	}()
	if err = send(KindHello, HelloFrame{ProtocolVersion: ProtocolVersion, Nonce: nonce}); err != nil {
		close(handshakeDone)
		if ctx.Err() != nil {
			result.Canceled = true
			return result, workerexec.ErrCanceled
		}
		return result, ErrDeliveryFailed
	}
	var hello runnerEvent
	select {
	case hello = <-events:
	case <-ctx.Done():
		close(handshakeDone)
		result.Canceled = true
		return result, workerexec.ErrCanceled
	}
	close(handshakeDone)
	handshakeTimer.Stop()
	var ready ReadyFrame
	if hello.err != nil || hello.kind != KindReady || DecodeBody(hello.body, &ready) != nil || ready.Nonce != nonce || ready.ProtocolVersion != ProtocolVersion || !ready.AcceptedInteractive || !ready.SessionInteractive || ready.SessionID == 0 || (pid != 0 && ready.RunnerPID != pid) {
		if ctx.Err() != nil {
			result.Canceled = true
			return result, workerexec.ErrCanceled
		}
		return result, ErrCallerDenied
	}
	id := c.ids.Add(1)
	if id == 0 || id > MaxRequestID {
		return result, ErrFrameBudget
	}
	frame := RequestFrame{RequestID: id, Argv: req.Argv, Dir: req.Dir, Env: req.Env, Stdin: req.Stdin, TimeoutMS: req.Timeout.Milliseconds(), MaxOutput: req.MaxOutputBytes, Interactive: true, Session: "interactive", Streaming: req.OnOutput != nil, DropExcessOutput: req.DropExcessOutput}
	if err = validateRequest(frame, ready.SessionID); err != nil {
		return result, err
	}
	watchDone := make(chan struct{})
	defer close(watchDone)
	go func() {
		select {
		case <-ctx.Done():
			timer := time.NewTimer(positive(c.cfg.CancelWaitTimeout, 5*time.Second))
			defer timer.Stop()
			select {
			case <-timer.C:
				_ = conn.Close()
			case <-watchDone:
			}
		case <-watchDone:
		}
	}()
	if err = send(KindRequest, frame); err != nil {
		return result, ErrDeliveryFailed
	}
	ctxDone := ctx.Done()
	canceled := false
	started := false
	var seq uint64
	var callbackErr error
	var stdout, stderr []byte
	for {
		select {
		case <-ctxDone:
			ctxDone = nil
			canceled = true
			if err = send(KindCancel, CancelFrame{RequestID: id}); err != nil {
				return result, ErrDeliveryFailed
			}
		case e, ok := <-events:
			if !ok || e.err != nil {
				return result, ErrDeliveryFailed
			}
			switch e.kind {
			case KindStarted:
				var s StartedFrame
				if DecodeBody(e.body, &s) != nil || s.RequestID != id || s.PID == 0 || started {
					return result, ErrProtocol
				}
				started = true
				result.Pid = int(s.PID)
				if req.OnStarted != nil {
					if canceled || ctx.Err() != nil {
						if !canceled {
							ctxDone = nil
							canceled = true
							if send(KindCancel, CancelFrame{RequestID: id}) != nil {
								return result, ErrDeliveryFailed
							}
						}
						continue
					}
					callbackErr = req.OnStarted(int(s.PID))
				}
				if callbackErr != nil {
					if ctx.Err() != nil {
						callbackErr = nil
						if !canceled {
							ctxDone = nil
							canceled = true
							if send(KindCancel, CancelFrame{RequestID: id}) != nil {
								return result, ErrDeliveryFailed
							}
						}
						continue
					}
					callbackErr = workerexec.ErrStartedCallback
					if send(KindCancel, CancelFrame{RequestID: id}) != nil {
						return result, ErrDeliveryFailed
					}
					continue
				}
				if send(KindDeliveryAck, DeliveryAckFrame{RequestID: id, Kind: KindStarted}) != nil {
					return result, ErrDeliveryFailed
				}
			case KindChunk:
				var chunk ChunkFrame
				if DecodeBody(e.body, &chunk) != nil || chunk.RequestID != id || !started || chunk.Seq != seq+1 || len(chunk.Data) == 0 || len(chunk.Data) > 64<<10 || (chunk.Stream != "STDOUT" && chunk.Stream != "STDERR") {
					return result, ErrProtocol
				}
				seq++
				if seq > MaxChunksPerRun {
					return result, ErrFrameBudget
				}
				if req.OnOutput != nil && callbackErr == nil {
					if canceled || ctx.Err() != nil {
						if !canceled {
							ctxDone = nil
							canceled = true
							if send(KindCancel, CancelFrame{RequestID: id}) != nil {
								return result, ErrDeliveryFailed
							}
						}
						continue
					}
					stream := workerexec.OutputStdout
					if chunk.Stream == "STDERR" {
						stream = workerexec.OutputStderr
					}
					if req.OnOutput(ctx, stream, chunk.Data) != nil {
						if ctx.Err() != nil {
							if !canceled {
								ctxDone = nil
								canceled = true
								if send(KindCancel, CancelFrame{RequestID: id}) != nil {
									return result, ErrDeliveryFailed
								}
							}
							continue
						}
						callbackErr = workerexec.ErrOutputCallback
						if send(KindCancel, CancelFrame{RequestID: id}) != nil {
							return result, ErrDeliveryFailed
						}
						continue
					}
				} else if req.OnOutput == nil {
					limit := req.MaxOutputBytes
					if limit == 0 {
						limit = workerexec.DefaultMaxOutputBytes
					}
					dest := &stdout
					if chunk.Stream == "STDERR" {
						dest = &stderr
					}
					if int64(len(*dest)+len(chunk.Data)) > limit {
						return result, ErrFrameBudget
					}
					*dest = append(*dest, chunk.Data...)
				}
				if callbackErr == nil && !canceled {
					if send(KindDeliveryAck, DeliveryAckFrame{RequestID: id, Kind: KindChunk, Seq: seq}) != nil {
						return result, ErrDeliveryFailed
					}
				}
			case KindFinished:
				var f FinishedFrame
				if DecodeBody(e.body, &f) != nil || f.RequestID != id || f.Result == nil {
					return result, ErrProtocol
				}
				result, err = ResultFromJSON(*f.Result)
				if err != nil {
					return result, err
				}
				if req.OnOutput == nil {
					result.Stdout, result.Stderr = stdout, stderr
				}
				// The final result was read and decoded. Signal the Runner before
				// it disconnects its native pipe (which drops unread buffers).
				// An older Runner may close first; losing this ACK must not erase
				// a result already received. Bound even an unresponsive peer.
				finalAckTimer := time.AfterFunc(positive(c.cfg.HandshakeTimeout, 5*time.Second), func() { _ = conn.Close() })
				_ = send(KindDeliveryAck, DeliveryAckFrame{RequestID: id, Kind: KindFinished})
				finalAckTimer.Stop()
				if callbackErr != nil {
					result.CallbackFailed = true
					return result, callbackErr
				}
				if canceled {
					result.Canceled = true
					return result, workerexec.ErrCanceled
				}
				for _, known := range []error{workerexec.ErrTimeout, workerexec.ErrCanceled, workerexec.ErrOutputCallback, workerexec.ErrStartedCallback, workerexec.ErrOutputLimit, workerexec.ErrContainment, workerexec.ErrStartFailed, workerexec.ErrWaitFailed} {
					if f.Error == known.Error() {
						return result, known
					}
				}
				if f.Error != "" {
					return result, ErrRunFailed
				}
				return result, nil
			case KindReject:
				return result, ErrRequestDenied
			default:
				return result, ErrProtocol
			}
		}
	}
}
