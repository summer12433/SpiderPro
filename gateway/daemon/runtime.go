package daemon

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync"
	"time"

	"crawler-platform/contracts/gateway/controlplane"
	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/postgres"
	redisstream "crawler-platform/contracts/gateway/redis"
	"crawler-platform/contracts/gateway/server"
	taskvalidator "crawler-platform/contracts/gateway/validator"
	agentv2 "crawler-platform/contracts/gen/agent/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
)

type ListenerFactory func(network, address string) (net.Listener, error)

type RelayPump interface {
	Publish(context.Context) (redisstream.PublishReport, error)
}

type PresenceReaper interface {
	ReapStaleWorkersOffline(context.Context, time.Duration) (int, error)
}

type RelayReconciler interface {
	PurgeStaleClaims(context.Context, int) (int, error)
}

type LogFunc func(format string, args ...any)

// SessionStopper ends live worker sessions before the gRPC GracefulStop
// window. GracefulStop never cancels stream contexts, so without this hook a
// connected Worker kept shutdown blocked until the hard-stop fallback fired
// (GATEWAY_DAEMON_SHUTDOWN_TIMEOUT, exit 1).
type SessionStopper interface {
	StopSessions()
}

// RuntimeInput is the fully assembled, already authenticated runtime. Open
// Runtime builds it from explicit files; tests can supply fakes without
// weakening the production constructor.
type RuntimeInput struct {
	Plan            Plan
	Source          SourcePlan
	Relay           RelayPlan
	Refresh         *RefreshLoop
	Server          *grpc.Server
	SessionStopper  SessionStopper
	RelayPump       RelayPump
	Control         *controlplane.Service
	ControlBus      *server.ControlBus
	LocalControl    *controlplane.LocalServer
	Presence        PresenceReaper
	Reconciler      RelayReconciler
	Listen          ListenerFactory
	ShutdownTimeout time.Duration
	RelayInterval   time.Duration
	Logf            LogFunc
	Closers         []func() error
}

// Runtime owns listener, loops, and graceful shutdown. Dependencies are
// always explicit and closed in reverse construction order.
type Runtime struct {
	plan            Plan
	refresh         *RefreshLoop
	server          *grpc.Server
	sessionStopper  SessionStopper
	relay           RelayPump
	autoRenewer     interface {
		FindLeasesNeedingRenewal(context.Context, time.Duration, int) ([]postgres.AutoLeaseCandidate, error)
	}
	control         *controlplane.Service
	controlBus      *server.ControlBus
	localControl    *controlplane.LocalServer
	presence        PresenceReaper
	reconciler      RelayReconciler
	listen          ListenerFactory
	shutdownTimeout time.Duration
	relayInterval   time.Duration
	logf            LogFunc
	closers         []func() error

	mu           sync.Mutex
	started      bool
	listener     net.Listener
	serveErr     chan error
	runCancel    context.CancelFunc
	relayDone    chan struct{}
	shutdownOnce sync.Once
	shutdownErr  error
	closeOnce    sync.Once
	closeErr     error
}

func NewRuntime(in RuntimeInput) (*Runtime, error) {
	if in.Refresh == nil || in.Server == nil {
		return nil, fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	if err := SourceAndRelayAgreement(in.Source, in.Relay); err != nil {
		return nil, err
	}
	if in.Listen == nil {
		in.Listen = net.Listen
	}
	if in.RelayPump == nil {
		return nil, fail("GATEWAY_DAEMON_RELAY_REQUIRED")
	}
	if in.ShutdownTimeout <= 0 || in.RelayInterval <= 0 {
		return nil, fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	if in.Logf == nil {
		in.Logf = func(string, ...any) {}
	}
	if in.Source.StreamName != in.Plan.StreamName || in.Relay.StreamName != in.Plan.StreamName ||
		in.Source.Group != in.Plan.ConsumerGroup || in.Source.Consumer != in.Plan.ConsumerName {
		return nil, fail("GATEWAY_DAEMON_RUNTIME_WIRING_MISMATCH")
	}
	if in.Plan.ListenNetwork == "" || in.Plan.ListenAddress == "" || in.Plan.TrustDomain == "" {
		return nil, fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	var autoRenewer interface {
		FindLeasesNeedingRenewal(context.Context, time.Duration, int) ([]postgres.AutoLeaseCandidate, error)
	}
	if r, ok := in.Presence.(interface {
		FindLeasesNeedingRenewal(context.Context, time.Duration, int) ([]postgres.AutoLeaseCandidate, error)
	}); ok {
		autoRenewer = r
	}
	return &Runtime{
		plan:            in.Plan,
		refresh:         in.Refresh,
		server:          in.Server,
		sessionStopper:  in.SessionStopper,
		relay:           in.RelayPump,
		autoRenewer:     autoRenewer,
		control:         in.Control,
		controlBus:      in.ControlBus,
		localControl:    in.LocalControl,
		presence:        in.Presence,
		reconciler:      in.Reconciler,
		listen:          in.Listen,
		shutdownTimeout: in.ShutdownTimeout,
		relayInterval:   in.RelayInterval,
		logf:            in.Logf,
		closers:         append([]func() error(nil), in.Closers...),
	}, nil
}

// ControlPlane returns the explicit durable control path used by the daemon.
// A nil result is possible only for connection-free test assembly; OpenRuntime
// always installs the PostgreSQL-backed service before it can bind.
func (r *Runtime) ControlPlane() *controlplane.Service {
	if r == nil {
		return nil
	}
	return r.control
}

// SendControlTask exposes the authenticated-session downlink after a durable
// control operation has committed. It accepts only CancelTask/LeaseRenew via
// server.ControlBus and never acknowledges PostgreSQL or Redis state.
func (r *Runtime) SendControlTask(ctx context.Context, worker string, task *agentv2.MasterTaskMessage) error {
	if r == nil || r.controlBus == nil {
		return fail("GATEWAY_DAEMON_CONTROL_BUS_UNAVAILABLE")
	}
	return r.controlBus.SendTask(ctx, worker, task)
}

func (r *Runtime) RequestCancel(ctx context.Context, principal identity.Principal, dispatchID, reason string) error {
	if r == nil || r.control == nil {
		return fail("GATEWAY_DAEMON_CONTROL_UNAVAILABLE")
	}
	return r.control.RequestCancel(ctx, principal, dispatchID, reason)
}

func (r *Runtime) RenewLease(ctx context.Context, principal identity.Principal, dispatchID, tokenSHA256 string, generation int64, seconds int) (time.Time, error) {
	if r == nil || r.control == nil {
		return time.Time{}, fail("GATEWAY_DAEMON_CONTROL_UNAVAILABLE")
	}
	return r.control.RenewLease(ctx, principal, dispatchID, tokenSHA256, generation, seconds)
}

func (r *Runtime) ReplaceExpiredDispatch(ctx context.Context, principal identity.Principal, oldDispatch, lossMessage,
	newAdmission, newAttempt, newDispatch, newMessage, idempotencyKey, leaseToken string,
	leaseSeconds int, taskPayload []byte) (controlplane.ReplacementCommit, error) {
	if r == nil || r.control == nil {
		return controlplane.ReplacementCommit{}, fail("GATEWAY_DAEMON_CONTROL_UNAVAILABLE")
	}
	return r.control.ReplaceExpiredDispatch(ctx, principal, oldDispatch, lossMessage, newAdmission,
		newAttempt, newDispatch, newMessage, idempotencyKey, leaseToken, leaseSeconds, taskPayload)
}

// Start binds the raw TCP listener, starts refresh/relay loops, then serves
// mTLS gRPC. server.NewServer owns the TLS handshake, so the listener itself
// must not be wrapped with TLS again.
func (r *Runtime) Start(ctx context.Context) error {
	if r == nil {
		return fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return fail("GATEWAY_DAEMON_CONTEXT_CANCELED")
	}
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return fail("GATEWAY_DAEMON_RUNTIME_ALREADY_STARTED")
	}
	listener, err := r.listen(r.plan.ListenNetwork, r.plan.ListenAddress)
	if err != nil {
		r.mu.Unlock()
		return fail("GATEWAY_DAEMON_LISTEN_FAILED")
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.listener = listener
	r.runCancel = cancel
	r.serveErr = make(chan error, 1)
	r.relayDone = make(chan struct{})
	r.started = true
	r.mu.Unlock()

	if err := r.refresh.Start(runCtx); err != nil {
		cancel()
		_ = listener.Close()
		r.mu.Lock()
		r.started = false
		r.listener = nil
		r.runCancel = nil
		r.serveErr = nil
		r.relayDone = nil
		r.mu.Unlock()
		return fail(stableOr("GATEWAY_DAEMON_REFRESH_START_FAILED", err))
	}
	if r.localControl != nil {
		if err := r.localControl.Start(); err != nil {
			r.refresh.Stop()
			cancel()
			_ = listener.Close()
			r.mu.Lock()
			r.started = false
			r.listener = nil
			r.runCancel = nil
			r.serveErr = nil
			r.relayDone = nil
			r.mu.Unlock()
			return fail(stableOr("GATEWAY_DAEMON_CONTROL_LOCAL_START_FAILED", err))
		}
	}
	go r.runRelay(runCtx)
	go func() {
		r.serveErr <- r.server.Serve(listener)
	}()
	r.logf("gateway daemon started listen=%s trust_domain=%s stream=%s", listener.Addr().String(), r.plan.TrustDomain, r.plan.StreamName)
	return nil
}

func (r *Runtime) runRelay(ctx context.Context) {
	defer close(r.relayDone)
	ticker := time.NewTicker(r.relayInterval)
	defer ticker.Stop()
	var lastAutoRenew time.Time
	for {
		if r.reconciler != nil {
			if _, err := r.reconciler.PurgeStaleClaims(ctx, r.plan.RelayBatch); err != nil && ctx.Err() == nil {
				r.logf("gateway relay claim purge failed code=%s", ErrorCode(err))
			}
		}
		if r.presence != nil {
			if _, err := r.presence.ReapStaleWorkersOffline(ctx, r.plan.Limits.IdleTimeout); err != nil && ctx.Err() == nil {
				r.logf("gateway presence reap failed code=%s", ErrorCode(err))
			}
		}
		report, err := r.relay.Publish(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.logf("gateway relay failed code=%s", ErrorCode(err))
		} else if report.Claimed > 0 || report.Published > 0 || report.Released > 0 {
			r.logf("gateway relay claimed=%d published=%d released=%d", report.Claimed, report.Published, report.Released)
		}
		if r.control != nil {
			claimed, retryErr := r.control.RetryOnce(ctx, 30*time.Second, 5*time.Second)
			if retryErr != nil && ctx.Err() == nil {
				r.logf("gateway control retry failed code=%s", ErrorCode(retryErr))
			} else if claimed {
				r.logf("gateway control retry claimed=1")
			}
			if r.autoRenewer != nil && time.Since(lastAutoRenew) >= 30*time.Second {
				lastAutoRenew = time.Now()
				cands, findErr := r.autoRenewer.FindLeasesNeedingRenewal(ctx, 10*time.Minute, 16)
				if findErr != nil && ctx.Err() == nil {
					r.logf("gateway auto lease scan failed code=%s", ErrorCode(findErr))
				}
				for _, c := range cands {
					if ctx.Err() != nil {
						return
					}
					if _, renErr := r.control.RenewLease(ctx, c.Principal, c.DispatchID, c.TokenSHA256, c.Generation, c.ExtendSeconds); renErr != nil {
						r.logf("gateway auto lease renew skipped dispatch=%s code=%s", c.DispatchID, ErrorCode(renErr))
					} else {
						r.logf("gateway auto lease renewed worker=%s dispatch=%s extend=%ds", c.Principal.WorkerID, c.DispatchID, c.ExtendSeconds)
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Wait blocks until the context closes, Serve exits, or refresh fails closed.
func (r *Runtime) Wait(ctx context.Context) error {
	if r == nil {
		return fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	r.mu.Lock()
	started, serveErr := r.started, r.serveErr
	r.mu.Unlock()
	if !started {
		return fail("GATEWAY_DAEMON_RUNTIME_NOT_STARTED")
	}
	refreshDone := r.refresh.Done()
	select {
	case <-ctx.Done():
		return nil
	case err := <-serveErr:
		if err == nil || errors.Is(err, grpc.ErrServerStopped) {
			return nil
		}
		return fail("GATEWAY_DAEMON_SERVE_FAILED")
	case <-refreshDone:
		if r.refresh.Closed() {
			return fail("GATEWAY_DAEMON_REFRESH_FAIL_CLOSED")
		}
		return nil
	}
}

func (r *Runtime) Address() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.listener == nil {
		return ""
	}
	return r.listener.Addr().String()
}

// Shutdown cancels loops and gives active RPCs a bounded GracefulStop window.
// The fallback Stop is intentional; a timed-out shutdown is reported by code,
// not hidden.
func (r *Runtime) Shutdown(ctx context.Context) error {
	if r == nil {
		return fail("GATEWAY_DAEMON_RUNTIME_CONFIG_INVALID")
	}
	r.mu.Lock()
	started := r.started
	r.mu.Unlock()
	if !started {
		return nil
	}
	r.shutdownOnce.Do(func() {
		r.mu.Lock()
		cancel, listener, relayDone := r.runCancel, r.listener, r.relayDone
		r.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		if r.sessionStopper != nil {
			r.sessionStopper.StopSessions()
		}
		if ctx == nil {
			ctx = context.Background()
		}
		shutdownCtx, shutdownCancel := context.WithTimeout(ctx, r.shutdownTimeout)
		defer shutdownCancel()
		done := make(chan struct{})
		go func() {
			r.server.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-shutdownCtx.Done():
			r.server.Stop()
			<-done
			r.shutdownErr = fail("GATEWAY_DAEMON_SHUTDOWN_TIMEOUT")
		}
		if listener != nil {
			_ = listener.Close()
		}
		if relayDone != nil {
			<-relayDone
		}
		r.refresh.Stop()
		if r.localControl != nil {
			_ = r.localControl.Close()
		}
		r.logf("gateway daemon stopped")
	})
	return r.shutdownErr
}

func (r *Runtime) ShutdownTimeout() time.Duration {
	if r == nil {
		return 0
	}
	return r.shutdownTimeout
}

func (r *Runtime) Close() error {
	if r == nil {
		return nil
	}
	r.closeOnce.Do(func() {
		for i := len(r.closers) - 1; i >= 0; i-- {
			if err := r.closers[i](); err != nil && r.closeErr == nil {
				r.closeErr = fail("GATEWAY_DAEMON_CLOSE_FAILED")
			}
		}
	})
	return r.closeErr
}

// Run is the process-level convenience path with the configured shutdown
// deadline. The runtime is not reusable after it returns.
func (r *Runtime) Run(ctx context.Context) error {
	if err := r.Start(ctx); err != nil {
		_ = r.Close()
		return err
	}
	waitErr := r.Wait(ctx)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), r.shutdownTimeout)
	defer cancel()
	shutdownErr := r.Shutdown(shutdownCtx)
	closeErr := r.Close()
	if waitErr != nil {
		return waitErr
	}
	if shutdownErr != nil {
		return shutdownErr
	}
	return closeErr
}

// OpenRuntime is the production composition root. It deliberately opens
// PostgreSQL and Redis before binding, seeds the identity snapshot, and only
// then constructs the mTLS gRPC server. Any failed dependency is fail-closed.
func OpenRuntime(ctx context.Context, configPath string, listen ListenerFactory, logf LogFunc) (*Runtime, error) {
	material, err := loadRuntimeMaterial(configPath)
	if err != nil {
		return nil, err
	}
	if listen == nil {
		listen = net.Listen
	}
	profiles, err := taskvalidator.NewSnapshotJSON(material.RuntimeProfiles, material.BrowserProfiles)
	if err != nil {
		return nil, fail("GATEWAY_DAEMON_PROFILE_SNAPSHOT_INVALID")
	}
	startupCtx, cancel := context.WithTimeout(ctx, material.StartupTimeout)
	defer cancel()
	var closers []func() error
	failOpen := func(code string) (*Runtime, error) {
		_ = closeAll(closers)
		return nil, fail(code)
	}
	gatewayPool, err := openPostgresPool(startupCtx, material.Config.PostgresDSN, "crawler_gateway", "crawler-gateway", material.MaxPostgresConns, material.ConnectTimeout)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_GATEWAY_PG_FAILED")
	}
	closers = append(closers, func() error { gatewayPool.Close(); return nil })
	relayPool, err := openPostgresPool(startupCtx, material.RelayDSN, "crawler_relay", "crawler-gateway-relay", material.MaxPostgresConns, material.ConnectTimeout)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_RELAY_PG_FAILED")
	}
	closers = append(closers, func() error { relayPool.Close(); return nil })
	redisClient := goredis.NewClient(&goredis.Options{
		Addr:                  material.Plan.RedisAddress,
		DB:                    material.Plan.RedisDB,
		Username:              material.RedisUsername,
		Password:              material.RedisPassword,
		TLSConfig:             material.RedisTLS,
		ClientName:            material.Plan.ConsumerName,
		DialTimeout:           material.ConnectTimeout,
		ReadTimeout:           redisCommandTimeout(material.ConnectTimeout, material.Plan.SourceBlock),
		WriteTimeout:          redisCommandTimeout(material.ConnectTimeout, material.Plan.SourceBlock),
		ContextTimeoutEnabled: true,
	})
	closers = append(closers, redisClient.Close)
	if err := redisClient.Ping(startupCtx).Err(); err != nil {
		return failOpen("GATEWAY_DAEMON_REDIS_CONNECT_FAILED")
	}
	adapter, err := redisstream.NewGoRedisClient(redisClient)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_REDIS_CLIENT_FAILED")
	}
	graph, err := Assemble(startupCtx, AssembleInput{Config: material.Config, Authenticator: nil, Redis: adapter})
	if err != nil {
		return failOpen("GATEWAY_DAEMON_ASSEMBLE_FAILED")
	}
	source, err := redisstream.NewSource(adapter, graph.Source.StreamName, graph.Source.Group, graph.Source.Consumer,
		graph.Source.Count, graph.Source.Block, graph.Source.MinIdle)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_SOURCE_FAILED")
	}
	backend, err := postgres.New(gatewayPool, source, profiles.Validate)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_BACKEND_FAILED")
	}
	connectionBackend, err := newRecoveryBackend(backend, source, backend)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_RECOVERY_CONFIG_INVALID")
	}
	refresh, err := NewRefreshLoop(backend, graph.Authenticator, graph.Plan.RefreshInterval, graph.Plan.RefreshFailLimit, nil)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_REFRESH_CONFIG_INVALID")
	}
	if err := refresh.Tick(startupCtx); err != nil {
		return failOpen(stableOr("GATEWAY_DAEMON_REFRESH_FAILED", err))
	}
	relayStore, err := postgres.NewRelayStore(relayPool)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_RELAY_STORE_FAILED")
	}
	publisher, err := redisstream.NewPublisher(relayStore, adapter, graph.Relay.StreamName, graph.Relay.Batch, graph.Relay.Lease)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_RELAY_CONFIG_INVALID")
	}
	certificate, err := tls.X509KeyPair(material.Config.ServerCertPEM, material.Config.ServerKeyPEM)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_TLS_MATERIAL_INVALID")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(material.Config.ClientCAPEM) {
		return failOpen("GATEWAY_DAEMON_CLIENT_CA_INVALID")
	}
	rpcServer, gateway, controlBus, err := server.NewServerWithControl(graph.Authenticator, certificate, roots, connectionBackend, graph.Plan.Limits)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_SERVER_CONFIG_INVALID")
	}
	control, err := controlplane.NewWithDownstream(backend, controlBus)
	if err != nil {
		return failOpen("GATEWAY_DAEMON_CONTROL_CONFIG_INVALID")
	}
	var localControl *controlplane.LocalServer
	if material.ControlSocket != "" {
		localControl, err = controlplane.NewLocalServer(control, material.ControlSocket, material.OperatorPolicy)
		if err != nil {
			return failOpen("GATEWAY_DAEMON_CONTROL_LOCAL_CONFIG_INVALID")
		}
	}
	runtime, err := NewRuntime(RuntimeInput{
		Plan:            graph.Plan,
		Source:          graph.Source,
		Relay:           graph.Relay,
		Refresh:         refresh,
		Server:          rpcServer,
		SessionStopper:  gateway,
		RelayPump:       publisher,
		Control:         control,
		ControlBus:      controlBus,
		LocalControl:    localControl,
		Presence:        backend,
		Reconciler:      relayStore,
		Listen:          listen,
		ShutdownTimeout: material.ShutdownTimeout,
		RelayInterval:   material.RelayInterval,
		Logf:            logf,
		Closers:         closers,
	})
	if err != nil {
		return failOpen(ErrorCode(err))
	}
	return runtime, nil
}

func openPostgresPool(ctx context.Context, dsn, role, application string, maxConns int32, connectTimeout time.Duration) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fail("GATEWAY_DAEMON_PG_DSN_INVALID")
	}
	if config.ConnConfig.RuntimeParams == nil {
		config.ConnConfig.RuntimeParams = make(map[string]string)
	}
	config.ConnConfig.RuntimeParams["role"] = role
	config.ConnConfig.RuntimeParams["application_name"] = application
	config.ConnConfig.RuntimeParams["client_encoding"] = "UTF8"
	config.ConnConfig.ConnectTimeout = connectTimeout
	config.MaxConns = maxConns
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fail("GATEWAY_DAEMON_PG_POOL_FAILED")
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fail("GATEWAY_DAEMON_PG_CONNECT_FAILED")
	}
	var current string
	if err := pool.QueryRow(ctx, "SELECT current_user").Scan(&current); err != nil || current != role {
		pool.Close()
		return nil, fail("GATEWAY_DAEMON_PG_ROLE_MISMATCH")
	}
	return pool, nil
}

func closeAll(closers []func() error) error {
	var first error
	for i := len(closers) - 1; i >= 0; i-- {
		if err := closers[i](); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func redisCommandTimeout(connectTimeout, sourceBlock time.Duration) time.Duration {
	timeout := connectTimeout
	if sourceBlock > 0 {
		timeout = sourceBlock + connectTimeout
	}
	if timeout < time.Second {
		timeout = time.Second
	}
	return timeout
}

var _ server.Backend = (*recoveryBackend)(nil)
