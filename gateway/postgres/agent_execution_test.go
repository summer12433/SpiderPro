package postgres

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net"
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
	recovery "crawler-platform/contracts/gen/recovery/v1"
	workeragent "crawler-platform/contracts/worker/agent"
	workercontrol "crawler-platform/contracts/worker/control"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Native PG17 + actual Gateway/mTLS + Worker Agent + actual Python. Dispatch
// source remains a controlled in-memory queue: no Redis/XACK/daemon claim.
func TestNativeWorkerAgentPythonExecution(t *testing.T) {
	testNativeWorkerAgent(t, false)
}
func TestNativeWorkerJournalReconnectReplaysWithoutSecondPython(t *testing.T) {
	testNativeWorkerAgent(t, true)
}

func TestNativeWorkerArchiveAfterLostTerminalAndLogACK(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, true)
}

func TestNativeWorkerMultiChunkArchiveRecovery(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, true, true)
}

func TestNativeWorkerLiveLogsCommitBeforeProcessExit(t *testing.T) {
	testNativeWorkerAgentScenario(t, false, false, false, true)
}

func TestNativeWorkerPreparationFailureCommitsFailed(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		name := "completed"
		if streaming {
			name = "streaming"
		}
		t.Run(name, func(t *testing.T) {
			testNativeWorkerAgentScenario(t, false, false, false, streaming, false, false, false, false, false, true)
		})
	}
}

func TestNativeWorkerRuntimeRejectionCommitsFailed(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		name := "completed"
		if streaming {
			name = "streaming"
		}
		t.Run(name, func(t *testing.T) {
			testNativeWorkerAgentScenario(t, false, false, false, streaming, false, false, false, false, false, true, true)
		})
	}
}

// Keep all real PG commits. Initial stdout seq0 is ACKed; all other initial
// log receipts and the terminal receipt are lost. Rebinding sends only tails.
type multiChunkArchiveBackend struct {
	server.Backend
	terminalLost atomic.Bool
	rebound      atomic.Int32
	mu           sync.Mutex
	commits      map[string]int
	commitError  string
}

func (b *multiChunkArchiveBackend) committed(stream string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.commits[stream]
}

func (b *multiChunkArchiveBackend) CommitDataBatch(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.DataCommit, error) {
	stream := m.GetDataBatch().Stream.String()
	record := m.GetDataBatch().Records[0]
	b.mu.Lock()
	b.commits[stream+"/"+strconv.FormatUint(*record.Seq, 10)]++
	b.mu.Unlock()
	result, err := b.Backend.CommitDataBatch(ctx, p, m)
	if err != nil {
		b.mu.Lock()
		var pg *Error
		if errors.As(err, &pg) {
			b.commitError = pg.Code
		} else {
			b.commitError = "UNCLASSIFIED_COMMIT_ERROR"
		}
		b.mu.Unlock()
	}
	if err != nil || result.AckThrough == nil {
		return result, err
	}
	if b.rebound.Load() == 0 && !(m.GetDataBatch().Stream == v2.StreamKind_STDOUT && *record.Seq == 0) {
		// PG really committed; deliberately withhold this wire receipt.
		result.AckThrough = nil
	}
	return result, nil
}

func (b *multiChunkArchiveBackend) CommitTerminal(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.TerminalCommit, error) {
	result, err := b.Backend.CommitTerminal(ctx, p, m)
	if err == nil && b.terminalLost.CompareAndSwap(false, true) {
		// Terminal PG COMMIT happened; force stream close before its receipt.
		return server.TerminalCommit{}, errors.New("owned post-commit receipt loss")
	}
	return result, err
}

func (b *multiChunkArchiveBackend) RebindArchive(ctx context.Context, p identity.Principal, request *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	result, err := b.Backend.(server.ArchiveBackend).RebindArchive(ctx, p, request)
	if err == nil {
		b.rebound.Add(1)
	}
	return result, err
}

type archiveDisconnectBackend struct {
	server.Backend
	terminalLost atomic.Bool
	rebound      atomic.Int32
}

func (b *archiveDisconnectBackend) CommitDataBatch(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.DataCommit, error) {
	result, err := b.Backend.CommitDataBatch(ctx, p, m)
	if err == nil && b.rebound.Load() == 0 {
		// Real PG commit, deliberately missing wire DurableAck.
		result.AckThrough = nil
	}
	return result, err
}
func (b *archiveDisconnectBackend) CommitTerminal(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.TerminalCommit, error) {
	result, err := b.Backend.CommitTerminal(ctx, p, m)
	if err == nil && b.terminalLost.CompareAndSwap(false, true) {
		// Terminal PG COMMIT happened; force stream close before its receipt.
		return server.TerminalCommit{}, errors.New("owned post-commit receipt loss")
	}
	return result, err
}
func (b *archiveDisconnectBackend) RebindArchive(ctx context.Context, p identity.Principal, request *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	result, err := b.Backend.(server.ArchiveBackend).RebindArchive(ctx, p, request)
	if err == nil {
		b.rebound.Add(1)
	}
	return result, err
}

type journalDisconnectBackend struct {
	server.Backend
	failed atomic.Bool
	queue  chan string
}

func (b *journalDisconnectBackend) CommitDataBatch(ctx context.Context, p identity.Principal, m *v2.WorkerTaskMessage) (server.DataCommit, error) {
	if b.failed.CompareAndSwap(false, true) {
		go func() { time.Sleep(300 * time.Millisecond); b.queue <- m.Envelope.DispatchId }()
		return server.DataCommit{}, errors.New("owned synthetic pre-commit failure")
	}
	return b.Backend.CommitDataBatch(ctx, p, m)
}
func testNativeWorkerAgent(t *testing.T, reconnect bool) {
	testNativeWorkerAgentScenario(t, reconnect, false)
}
func testNativeWorkerAgentScenario(t *testing.T, reconnect, archive bool, scenario ...bool) {
	multiChunk := len(scenario) > 0 && scenario[0]
	live := len(scenario) > 1 && scenario[1]
	liveArchive := len(scenario) > 2 && scenario[2]
	postCommitDisconnect := len(scenario) > 3 && scenario[3]
	controlled := len(scenario) > 4 && scenario[4]
	managedRunner := len(scenario) > 5 && scenario[5]
	realRedis := len(scenario) > 6 && scenario[6]
	prestartFailure := len(scenario) > 7 && scenario[7]
	runtimeRejection := len(scenario) > 8 && scenario[8]
	f := native(t)
	var redisPublish func()
	var redisVerify func(string)
	if realRedis {
		redisPublish, redisVerify = nativeRedisLogScenario(t, f)
	}
	code, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(code, ".cache", "s3-pg-agent")
	if os.MkdirAll(cache, 0700) != nil {
		t.Fatal("cache create failed")
	}
	dir, err := os.MkdirTemp(cache, "owned-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	python := filepath.Join(code, ".venv", "Scripts", "python.exe")
	if os.PathSeparator != '\\' {
		python = filepath.Join(code, ".venv", "bin", "python")
	}
	if _, err = os.Stat(python); err != nil {
		t.Fatal("locked Python missing")
	}
	ca, key, roots := pki(t)
	f.client = leaf(t, ca, key, f.principal.WorkerID, false)
	f.certificate = leaf(t, ca, key, "", true)
	f.roots = roots
	f.principal.CertificateSHA256 = digest(f.client.Certificate[0])
	_, err = f.pool.Exec(context.Background(), `INSERT INTO crawler.worker_certificates(certificate_sha256,worker_id,not_before,not_after,registered_by) VALUES($1,$2,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '1 hour','fixture')`, f.principal.CertificateSHA256, f.principal.WorkerID)
	if err != nil {
		t.Fatal("test cert registration failed")
	}
	run, _ := uuid()
	attempt, _ := uuid()
	dispatch, _ := uuid()
	message, _ := uuid()
	token := "synthetic-owned-agent-lease-only"
	body := map[string]any{"schema": "crawler.task.v2", "run_id": run, "attempt_id": attempt, "dispatch_id": dispatch, "message_id": dispatch, "worker_id": f.principal.WorkerID, "lease_token": token, "fencing_generation": 1, "created_at": time.Now().UTC().Format(time.RFC3339Nano), "project_version_id": "owned-agent-test", "timeout_sec": 10, "entrypoint": map[string]any{"mode": "argv", "argv": []string{python, "-c", "import sys; open('executions.txt','a').write('1'); print('pg-agent-out'); print('pg-agent-err', file=sys.stderr)"}, "workdir": dir}}
	if multiChunk {
		body["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import sys; open('executions.txt','a').write('1'); sys.stdout.buffer.write(bytes(range(256))*512+b'out-tail-17-bytes!'); sys.stderr.buffer.write(b'\\xff'*65536+b'err-tail')"}, "workdir": dir}
	}
	if live {
		body["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import os,sys,time; open('executions.txt','a').write('1'); sys.stdout.buffer.write(b'live-head'); sys.stdout.buffer.flush();\nwhile not os.path.exists('release.txt'): time.sleep(0.01)\nsys.stdout.buffer.write(b'live-tail'); sys.stdout.buffer.flush(); sys.stderr.buffer.write(b'live-err')"}, "workdir": dir}
	}
	if liveArchive {
		body["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", liveFaultMatrixScript}, "workdir": dir}
	}
	if controlled {
		body["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "-c", "import os,sys,time;open('executions.txt','a').write('1');open('pid.txt','w').write(str(os.getpid()));sys.stdout.buffer.write(b'live-head');sys.stdout.flush();time.sleep(30)"}, "workdir": dir}
	}
	var managedHandler workeragent.TaskHandler
	if managedRunner {
		managedHandler = nativeManagedRunnerHandler(t, dir, python)
		body["project_version_id"] = "owned-managed-runner-v1"
		body["entrypoint"] = map[string]any{"mode": "argv", "argv": []string{python, "main.py"}, "workdir": "."}
		body["browser"] = map[string]any{"required": true, "mode": "headful", "session": "interactive"}
		body["worker_selector"] = map[string]any{"interactive": true}
	}
	tx, err := f.pool.Begin(context.Background())
	if err != nil {
		t.Fatal("admission begin failed")
	}
	defer rollback(tx)
	_, _ = admitForTest(t, tx, run, "owned-agent-test", attempt, dispatch, message, f.principal.WorkerID, token, 600, body)
	if tx.Commit(context.Background()) != nil {
		t.Fatal("admission commit failed")
	}
	auth, err := identity.NewAuthenticator(f.principal.TrustDomain, map[string][]string{f.principal.WorkerID: {f.principal.CertificateSHA256}})
	if err != nil {
		t.Fatal(err)
	}
	var backend server.Backend = f.backend
	var archiveBackend *archiveDisconnectBackend
	var multiBackend *multiChunkArchiveBackend
	if reconnect {
		backend = &journalDisconnectBackend{Backend: f.backend, queue: f.source.queue}
	}
	if archive {
		archiveBackend = &archiveDisconnectBackend{Backend: f.backend}
		backend = archiveBackend
	}
	if multiChunk {
		multiBackend = &multiChunkArchiveBackend{Backend: f.backend, commits: map[string]int{}}
		backend = multiBackend
	}
	var postCommitBackend *livePostCommitBackend
	if postCommitDisconnect {
		postCommitBackend = &livePostCommitBackend{Backend: f.backend, queue: f.source.queue, dispatch: dispatch}
		backend = postCommitBackend
	}
	var observedControls *observedControlBackend
	var bus *server.ControlBus
	if controlled {
		observedControls = &observedControlBackend{Backend: f.backend}
		backend = observedControls
	}
	var srv *grpc.Server
	if controlled {
		srv, _, bus, err = server.NewServerWithControl(auth, f.certificate, f.roots, backend, server.DefaultLimits())
	} else {
		srv, err = server.NewServer(auth, f.certificate, f.roots, backend, server.DefaultLimits())
	}
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	served := make(chan struct{})
	go func() { _ = srv.Serve(listener); close(served) }()
	defer func() {
		srv.Stop()
		_ = listener.Close()
		select {
		case <-served:
		case <-time.After(3 * time.Second):
			t.Error("server cleanup timeout")
		}
	}()
	write := func(name, kind string, data []byte) string {
		p := filepath.Join(dir, name)
		if os.WriteFile(p, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: data}), 0600) != nil {
			t.Fatal("owned material write failed")
		}
		return p
	}
	keyBytes, err := x509.MarshalECPrivateKey(f.client.PrivateKey.(*ecdsa.PrivateKey))
	if err != nil {
		t.Fatal(err)
	}
	cfg := workeragent.Config{WorkerID: f.principal.WorkerID, GatewayAddress: listener.Addr().String(), ServerName: "gateway.example.invalid", CATLSCertFile: write("ca.pem", "CERTIFICATE", ca.Raw), ClientCertFile: write("worker.pem", "CERTIFICATE", f.client.Certificate[0]), ClientKeyFile: write("key.pem", "EC PRIVATE KEY", keyBytes), HeartbeatInterval: 100 * time.Millisecond, DialTimeout: 3 * time.Second, ReconnectBackoffInitial: 100 * time.Millisecond, ReconnectBackoffMax: 200 * time.Millisecond}
	cfg.StreamingEnabled = live
	cfg.ControlsEnabled = controlled
	cfg.ManagedProjectsEnabled = managedRunner
	cfg.InteractiveEnabled = managedRunner
	if postCommitDisconnect {
		cfg.MaxReconnects = 2
	}
	transport, err := workeragent.NewGRPCTransport(cfg)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := workeragent.OpenJournal(filepath.Join(dir, "journal.json"), cfg.WorkerID)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	var handler workeragent.TaskHandler = workeragent.JSONProcessHandler{}
	if prestartFailure {
		h := workeragent.JSONProcessHandler{Prepare: func(context.Context, *v2.MasterTaskMessage) (*v2.MasterTaskMessage, error) {
			return nil, errors.New("fixture project preparation rejected")
		}}
		if runtimeRejection {
			h.Prepare = nil
			h.AllowedExecutables = []string{filepath.Join(dir, "not-allowed-runtime")}
		}
		handler = h
	}
	if managedRunner {
		handler = managedHandler
	}
	var observed *liveObservedHandler
	if postCommitDisconnect {
		observed = &liveObservedHandler{done: make(chan struct{})}
		handler = observed
	}
	trace := &liveReceiptTrace{}
	var agentTransport workeragent.Transport = transport
	if archive {
		agentTransport = workeragent.TransportFunc(func(c context.Context) (workeragent.Session, error) {
			s, e := transport.Dial(c)
			if e != nil {
				return nil, e
			}
			return &liveTraceSession{Session: s, trace: trace}, nil
		})
	}
	var agent *workeragent.Agent
	if controlled {
		controlStore, openErr := workercontrol.OpenFileStore(filepath.Join(dir, "controls.json"))
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer controlStore.Close()
		agent, err = workeragent.NewControlled(cfg, agentTransport, handler, journal, controlStore)
	} else {
		agent, err = workeragent.NewWithJournal(cfg, agentTransport, handler, journal)
	}
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- agent.Run(ctx) }()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Error("Agent cleanup timeout")
		}
	}()
	if realRedis {
		redisPublish()
	} else {
		f.source.queue <- dispatch
	}
	deadline := time.Now().Add(10 * time.Second)
	if prestartFailure {
		for {
			var state, failure string
			var count, started, exit, records int
			err = f.pool.QueryRow(ctx, `SELECT a.state,coalesce(a.failure_kind,''),
 (SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1),
 CASE WHEN a.started_at IS NULL THEN 0 ELSE 1 END,
 CASE WHEN a.exit_code IS NULL THEN 0 ELSE 1 END,
 (SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1)
 FROM crawler.run_attempts a WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &failure, &count, &started, &exit, &records)
			if err != nil {
				t.Fatal("prestart failure state query failed")
			}
			if state == "FAILED" && count == 1 {
				want := "EXECUTION_FAILURE"
				if runtimeRejection {
					want = "RUNTIME_UNAVAILABLE"
				}
				if failure != want || started != 0 || exit != 0 || records != 0 {
					t.Fatalf("prestart failure fabricated execution evidence: failure=%s started=%d exit=%d records=%d", failure, started, exit, records)
				}
				var runState string
				if f.pool.QueryRow(ctx, `SELECT state FROM crawler.runs WHERE run_id=$1`, run).Scan(&runState) != nil || runState != "FAILED" {
					t.Fatal("run projection did not converge to FAILED")
				}
				if _, err := os.Stat(filepath.Join(dir, "executions.txt")); !os.IsNotExist(err) {
					t.Fatal("rejected prestart task executed Python")
				}
				return
			}
			select {
			case e := <-done:
				done <- e
				t.Fatalf("Agent ended before durable FAILED: %v", e)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("prestart failure remained unresolved: state=%s", state)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if controlled {
		checkNativeControlledWorker(t, f, ctx, dir, dispatch, attempt, token, bus, observedControls, deadline)
		return
	}
	if postCommitDisconnect {
		checkNativeLivePostCommitDisconnect(t, f, ctx, done, observed, postCommitBackend, dispatch, attempt, dir)
		return
	}
	if liveArchive {
		releaseNativeLiveFaultBlocks(t, f, ctx, dispatch, attempt, dir, deadline, done, multiBackend)
	} else if live {
		for {
			var state string
			var records, resolutions int
			err = f.pool.QueryRow(ctx, `SELECT a.state,(SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1 AND data=convert_to('live-head','UTF8')),(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1) FROM crawler.run_attempts a WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &records, &resolutions)
			if err != nil {
				t.Fatal(err)
			}
			if records == 1 {
				if state != "RUNNING" || resolutions != 0 {
					t.Fatal("live log only committed after process exit")
				}
				raw, e := readObservedJournal(filepath.Join(dir, "journal.json"))
				var image struct {
					Records map[string]struct {
						Phase string `json:"phase"`
						Data  []struct {
							Acked bool `json:"acked"`
						} `json:"data"`
					} `json:"records"`
				}
				if e == nil && json.Unmarshal(raw, &image) == nil && image.Records[dispatch].Phase == "EXECUTING" && len(image.Records[dispatch].Data) > 0 && image.Records[dispatch].Data[0].Acked {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("live log/ACK not durable before release")
			}
			time.Sleep(10 * time.Millisecond)
		}
		if os.WriteFile(filepath.Join(dir, "release.txt"), []byte("release"), 0600) != nil {
			t.Fatal("release fixture")
		}
	}
	for {
		var state string
		var count int
		err = f.pool.QueryRow(ctx, `SELECT a.state,(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1) FROM crawler.run_attempts a WHERE attempt_id=$2`, dispatch, attempt).Scan(&state, &count)
		if err != nil {
			t.Fatal("state query failed")
		}
		if state == "SUCCEEDED" && count == 1 {
			break
		}
		select {
		case e := <-done:
			done <- e
			t.Fatalf("Agent ended before durable terminal: %v", e)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("durable terminal timeout state=%s", state)
		}
		time.Sleep(20 * time.Millisecond)
	}
	var inbox, records, started int
	err = f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM crawler.dispatch_inbox WHERE dispatch_id=$1),(SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1 AND seq=0 AND record_sha256=encode(sha256(data),'hex')),(SELECT count(*) FROM crawler.run_attempts WHERE attempt_id=$2 AND started_at IS NOT NULL AND exit_code=0)`, dispatch, attempt).Scan(&inbox, &records, &started)
	if err != nil || inbox != 1 || records != 2 || started != 1 {
		t.Fatalf("commit evidence inbox=%d logs=%d started=%d", inbox, records, started)
	}
	if archive {
		// No second source entry is ever enqueued. The new, separate recovery
		// RPC must find the Worker RESULT from its redacted local journal.
		for {
			raw, readErr := readObservedJournal(filepath.Join(dir, "journal.json"))
			var image struct {
				Records map[string]struct {
					Phase        string `json:"phase"`
					TerminalAck  bool   `json:"terminal_ack"`
					TerminalSent bool   `json:"terminal_sent"`
					Data         []struct {
						Acked bool `json:"acked"`
						Sent  bool `json:"sent"`
					} `json:"data"`
				} `json:"records"`
			}
			expectedBlocks := 2
			rebinds := archiveBackend.rebound.Load()
			if multiChunk {
				expectedBlocks = 5
				rebinds = multiBackend.rebound.Load()
			}
			if readErr == nil && json.Unmarshal(raw, &image) == nil {
				r := image.Records[dispatch]
				all := r.TerminalAck && len(r.Data) == expectedBlocks
				for _, d := range r.Data {
					all = all && d.Acked
				}
				if all && rebinds == 1 {
					break
				}
			}
			if time.Now().After(deadline) {
				r := image.Records[dispatch]
				t.Fatalf("terminal archive recovery timeout phase=%s terminal_sent=%t terminal_ack=%t blocks=%v rebinds=%d trace=%v", r.Phase, r.TerminalSent, r.TerminalAck, r.Data, rebinds, trace.snapshot())
			}
			time.Sleep(20 * time.Millisecond)
		}
		var batches, resolutions int
		expectedBlocks := 2
		if multiChunk {
			expectedBlocks = 5
		}
		if f.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM crawler.stream_batches WHERE dispatch_id=$1),(SELECT count(*) FROM crawler.dispatch_resolutions WHERE dispatch_id=$1)`, dispatch).Scan(&batches, &resolutions) != nil || batches != expectedBlocks || resolutions != 1 {
			t.Fatal("archive replay duplicated batches or terminal")
		}
		if f.pool.QueryRow(ctx, `SELECT count(*) FROM crawler.stream_records WHERE dispatch_id=$1`, dispatch).Scan(&records) != nil || records != expectedBlocks {
			t.Fatal("archive missing original-attempt log records")
		}
	}
	rows, err := f.pool.Query(ctx, `SELECT stream,seq,data,record_sha256 FROM crawler.stream_records WHERE dispatch_id=$1 ORDER BY stream,seq`, dispatch)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	found := map[string]string{}
	nextSeq := map[string]int64{}
	for rows.Next() {
		var stream string
		var data []byte
		var seq int64
		var hash string
		if rows.Scan(&stream, &seq, &data, &hash) != nil {
			t.Fatal("stream read failed")
		}
		if seq != nextSeq[stream] || digest(data) != hash {
			t.Fatal("stream seq/digest mismatch")
		}
		nextSeq[stream]++
		found[stream] += string(data)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if multiChunk {
		pattern := make([]byte, 256)
		for i := range pattern {
			pattern[i] = byte(i)
		}
		wantOut := append(bytes.Repeat(pattern, 512), []byte("out-tail-17-bytes!")...)
		wantErr := append(bytes.Repeat([]byte{0xff}, 65536), []byte("err-tail")...)
		if liveArchive {
			wantOut, wantErr = []byte("\x00\xffout0out1out2"), []byte("\xfeerr0err1")
		}
		if !bytes.Equal([]byte(found["STDOUT"]), wantOut) || !bytes.Equal([]byte(found["STDERR"]), wantErr) || nextSeq["STDOUT"] != 3 || nextSeq["STDERR"] != 2 {
			t.Fatal("multichunk exact binary recovery failed")
		}
		for _, key := range []string{"STDOUT/0", "STDOUT/1", "STDOUT/2", "STDERR/0", "STDERR/1"} {
			want := 2
			if key == "STDOUT/0" {
				want = 1
			}
			if multiBackend.committed(key) != want {
				t.Fatalf("replayed wrong blocks %s count=%d", key, multiBackend.committed(key))
			}
		}
		raw, err := readObservedJournal(filepath.Join(dir, "journal.json"))
		var image struct {
			Version int `json:"version"`
			Records map[string]struct {
				Data []struct {
					Wire  []byte `json:"wire"`
					Acked bool   `json:"acked"`
				} `json:"data"`
			} `json:"records"`
		}
		if err != nil || json.Unmarshal(raw, &image) != nil || image.Version != 3 {
			t.Fatal("journal current version missing")
		}
		for _, d := range image.Records[dispatch].Data {
			m := &v2.WorkerTaskMessage{}
			if proto.Unmarshal(d.Wire, m) != nil || !d.Acked || len(m.GetDataBatch().Records[0].Data) != 0 {
				t.Fatal("multichunk crop/dedup metadata lost")
			}
		}
	} else if live {
		if found["STDOUT"] != "live-headlive-tail" || found["STDERR"] != "live-err" || nextSeq["STDOUT"] != 2 || nextSeq["STDERR"] != 1 {
			t.Fatal("live stream seq/raw bytes changed")
		}
	} else if found["STDOUT"] != "pg-agent-out\r\n" && found["STDOUT"] != "pg-agent-out\n" {
		t.Fatal("stdout persistence mismatch")
	}
	if !multiChunk && !live && found["STDERR"] != "pg-agent-err\r\n" && found["STDERR"] != "pg-agent-err\n" {
		t.Fatal("stderr persistence mismatch")
	}
	raw, err := os.ReadFile(filepath.Join(dir, "executions.txt"))
	if err != nil || string(raw) != "1" {
		t.Fatal("script was lost or executed twice")
	}
	if realRedis {
		redisVerify(dispatch)
	}
}
