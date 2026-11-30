package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	gw "crawler-platform/contracts/gen/gateway/v1"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	workeragent "crawler-platform/contracts/worker/agent"
	"google.golang.org/grpc/status"
)

type liveReceiptTrace struct {
	mu   sync.Mutex
	rows []string
}

func (t *liveReceiptTrace) add(row string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.rows = append(t.rows, row)
}
func (t *liveReceiptTrace) snapshot() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]string(nil), t.rows...)
}

type liveTraceSession struct {
	workeragent.Session
	trace *liveReceiptTrace
}

func (s *liveTraceSession) Recv() (*gw.MasterFrame, error) {
	f, err := s.Session.Recv()
	if err != nil {
		s.trace.add("recv-error:" + status.Code(err).String())
	}
	if f != nil && f.GetTask() != nil && f.GetTask().GetDurableAck() != nil {
		a := f.GetTask().GetDurableAck()
		s.trace.add("ack:" + a.Stream.String() + "/" + strconv.FormatUint(a.GetAckThrough(), 10))
	}
	return f, err
}
func (s *liveTraceSession) Send(f *gw.WorkerFrame) error {
	if f != nil && f.GetTask() != nil && f.GetTask().GetDataBatch() != nil {
		b := f.GetTask().GetDataBatch()
		s.trace.add("send:" + b.Stream.String() + "/" + strconv.FormatUint(b.Records[0].GetSeq(), 10))
	}
	return s.Session.Send(f)
}
func (s *liveTraceSession) RebindArchive(ctx context.Context, r *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	response, err := s.Session.(workeragent.ArchiveRebinder).RebindArchive(ctx, r)
	s.trace.add("rebind:" + status.Code(err).String())
	return response, err
}

// Handshake after each small emission: OS pipe read sizes cannot coalesce two
// records in one stream, and the first four must commit while Python is alive.
const liveFaultMatrixScript = `import os,sys,time
open('executions.txt','a').write('1')
chunks=[(sys.stdout,b'\x00\xffout0'),(sys.stderr,b'\xfeerr0'),(sys.stdout,b'out1'),(sys.stderr,b'err1'),(sys.stdout,b'out2')]
for i,(pipe,data) in enumerate(chunks):
 pipe.buffer.write(data); pipe.buffer.flush()
 if i<4:
  while not os.path.exists('step'+str(i+1)): time.sleep(0.005)
`

func TestNativeWorkerLiveMultiBlockArchiveRecovery(t *testing.T) {
	for i := 0; i < 5; i++ {
		t.Run("handshake-"+strconv.Itoa(i), func(t *testing.T) {
			testNativeWorkerAgentScenario(t, false, true, true, true, true)
		})
	}
}

func TestNativeWorkerLivePostCommitDisconnectNeverReexecutes(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, false, false, true, false, true)
}

func releaseNativeLiveFaultBlocks(t *testing.T, f *fixture, ctx context.Context, dispatch, attempt, dir string, deadline time.Time, done chan error, backend *multiChunkArchiveBackend) {
	t.Helper()
	for i := 0; i < 4; i++ {
		for {
			select {
			case err := <-done:
				done <- err
				t.Fatalf("live multi-block Agent ended at block=%d: %v", i, err)
			default:
			}
			var state string
			var records, resolutions int
			if err := f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1),(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1) FROM crawler.run_attempts WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &records, &resolutions); err != nil {
				t.Fatal("live matrix PG query failed")
			}
			raw, err := readObservedJournal(filepath.Join(dir, "journal.json"))
			var image struct {
				Records map[string]struct {
					Phase string `json:"phase"`
					Data  []struct {
						Sent  bool `json:"sent"`
						Acked bool `json:"acked"`
					} `json:"data"`
				} `json:"records"`
			}
			parsed := err == nil && json.Unmarshal(raw, &image) == nil
			if records == i+1 && parsed {
				r := image.Records[dispatch]
				if state != "RUNNING" || resolutions != 0 || r.Phase != "EXECUTING" {
					t.Fatal("multi-block live commits happened after terminal")
				}
				if len(r.Data) == i+1 && r.Data[0].Acked && r.Data[i].Sent {
					for j, d := range r.Data {
						if j > 0 && d.Acked {
							t.Fatal("withheld log ACK was fabricated")
						}
					}
					break
				}
			}
			if time.Now().After(deadline) {
				r := image.Records[dispatch]
				backend.mu.Lock()
				errorCode := backend.commitError
				counts := make(map[string]int)
				for k, v := range backend.commits {
					counts[k] = v
				}
				backend.mu.Unlock()
				var releases []bool
				for n := 0; n < 4; n++ {
					_, e := os.Stat(filepath.Join(dir, "step"+string(rune('1'+n))))
					releases = append(releases, e == nil)
				}
				t.Fatalf("live multi-block handshake timeout block=%d state=%s PG_records=%d resolutions=%d local_phase=%s local_records=%d parsed=%t backend_error=%s commits=%v releases=%v", i, state, records, resolutions, r.Phase, len(r.Data), parsed, errorCode, counts, releases)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if err := os.WriteFile(filepath.Join(dir, "step"+string(rune('1'+i))), []byte("release"), 0600); err != nil {
			t.Fatal("live matrix release failed")
		}
	}
}

type liveObservedHandler struct {
	calls atomic.Int32
	done  chan struct{}
}

func (h *liveObservedHandler) Handle(ctx context.Context, m *v2.MasterTaskMessage, start func() error) (workeragent.RunResult, error) {
	return workeragent.JSONProcessHandler{}.Handle(ctx, m, start)
}
func (h *liveObservedHandler) HandleStreaming(ctx context.Context, m *v2.MasterTaskMessage, start func() error, emit func(context.Context, v2.StreamKind, []byte) error) (workeragent.RunResult, error) {
	h.calls.Add(1)
	defer func() {
		if h.calls.Load() == 1 {
			close(h.done)
		}
	}()
	return workeragent.JSONProcessHandler{}.HandleStreaming(ctx, m, start, emit)
}

type livePostCommitBackend struct {
	server.Backend
	queue    chan string
	dispatch string
	commits  atomic.Int32
	offers   atomic.Int32
	hellos   atomic.Int32
}

func (b *livePostCommitBackend) RecordHello(ctx context.Context, p identity.Principal, connection, version string) error {
	if err := b.Backend.RecordHello(ctx, p, connection, version); err != nil {
		return err
	}
	// Deliver only after the second authenticated Hello. Enqueueing inside
	// CommitDataBatch lets the old stream's offer goroutine consume the entry
	// before its transport closes, which does not test reconnect redelivery.
	if b.hellos.Add(1) == 2 {
		select {
		case b.queue <- b.dispatch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (b *livePostCommitBackend) NextOffer(ctx context.Context, p identity.Principal) (*v2.MasterTaskMessage, error) {
	m, err := b.Backend.NextOffer(ctx, p)
	if err == nil && m != nil {
		b.offers.Add(1)
	}
	return m, err
}
func (b *livePostCommitBackend) CommitDataBatch(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.DataCommit, error) {
	commit, err := b.Backend.CommitDataBatch(ctx, p, m)
	if err == nil && b.commits.Add(1) == 1 {
		// Real PG COMMIT, then drop the stream. RecordHello on the next
		// connection redelivers this same dispatch, never on the dying stream.
		return server.DataCommit{}, errors.New("owned lost receipt after durable live commit")
	}
	return commit, err
}
func checkNativeLivePostCommitDisconnect(t *testing.T, f *fixture, ctx context.Context, done chan error, h *liveObservedHandler, b *livePostCommitBackend, dispatch, attempt, dir string) {
	t.Helper()
	select {
	case err := <-done:
		done <- err // preserve the parent's cleanup rendezvous
		if err == nil || err.Error() != "WORKER_AGENT_EFFECT_UNKNOWN" {
			t.Fatalf("unknown live replay did not fail closed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("live disconnect/reoffer timeout")
	}
	select {
	case <-h.done:
	default:
		t.Fatal("contained process handler not reaped")
	}
	if h.calls.Load() != 1 || b.offers.Load() != 2 || b.commits.Load() != 1 {
		t.Fatalf("live reoffer re-executed or skipped recovery: calls=%d offers=%d commits=%d", h.calls.Load(), b.offers.Load(), b.commits.Load())
	}
	var state string
	var records, resolutions int
	if err := f.pool.QueryRow(ctx, `SELECT state,(SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1 AND data=convert_to('live-head','UTF8')),(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1) FROM crawler.run_attempts WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &records, &resolutions); err != nil || state != "RUNNING" || records != 1 || resolutions != 0 {
		t.Fatalf("disconnected execution minted PG terminal: state=%s logs=%d resolutions=%d", state, records, resolutions)
	}
	raw, err := readObservedJournal(filepath.Join(dir, "journal.json"))
	var image struct {
		Records map[string]struct {
			Phase    string `json:"phase"`
			Terminal []byte `json:"terminal"`
			Data     []struct {
				Acked bool   `json:"acked"`
				Wire  []byte `json:"wire"`
			} `json:"data"`
		} `json:"records"`
	}
	if err != nil || json.Unmarshal(raw, &image) != nil {
		t.Fatal("partial journal unreadable")
	}
	r := image.Records[dispatch]
	if r.Phase != "EXECUTING" || len(r.Terminal) != 0 || len(r.Data) != 1 || r.Data[0].Acked {
		t.Fatal("partial unknown spool/ACK lost")
	}
	count, err := os.ReadFile(filepath.Join(dir, "executions.txt"))
	if err != nil || string(count) != "1" {
		t.Fatal("Python executed twice")
	}
}
