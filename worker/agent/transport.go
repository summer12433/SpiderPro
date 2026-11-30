package agent

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"sync"
	"time"

	controlv1 "crawler-platform/contracts/gen/control/v1"
	gw "crawler-platform/contracts/gen/gateway/v1"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
)

// Session is the transport surface the Agent needs.  Keeping it an interface
// lets the lifecycle run over an in-memory fake or bufconn without a real
// Master, while production uses the gRPC implementation below.
type Session interface {
	// Send transmits one WorkerFrame. Implementations serialize internally.
	Send(*gw.WorkerFrame) error
	// Recv blocks for the next MasterFrame and returns a non-nil error once
	// the session is gone.
	Recv() (*gw.MasterFrame, error)
	// Close terminates the session. It is safe to call more than once.
	Close() error
}

// Transport establishes outbound sessions. It never accepts inbound
// connections: the Worker is always the initiator.
type Transport interface {
	Dial(ctx context.Context) (Session, error)
}

// TransportFunc adapts a function to Transport.
type TransportFunc func(ctx context.Context) (Session, error)

func (f TransportFunc) Dial(ctx context.Context) (Session, error) { return f(ctx) }

// GRPCTransport is the production Transport. It is created only from a fully
// validated Config; there is no insecure or skip-verify mode.
type GRPCTransport struct {
	cfg Config
}

func NewGRPCTransport(cfg Config) (*GRPCTransport, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &GRPCTransport{cfg: cfg}, nil
}

// ClientTLSConfig loads PEM material from the configured paths.  Private key
// bytes never leave tls.LoadX509KeyPair and are never logged or returned.
func (t *GRPCTransport) ClientTLSConfig() (*tls.Config, error) {
	return clientTLSConfig(t.cfg)
}

func clientTLSConfig(cfg Config) (*tls.Config, error) {
	caPEM, err := os.ReadFile(cfg.CATLSCertFile)
	if err != nil {
		return nil, errors.New("WORKER_AGENT_CA_READ_FAILED")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("WORKER_AGENT_CA_INVALID")
	}
	cert, err := tls.LoadX509KeyPair(cfg.ClientCertFile, cfg.ClientKeyFile)
	if err != nil {
		return nil, errors.New("WORKER_AGENT_CLIENT_KEYPAIR_INVALID")
	}
	if len(cert.Certificate) == 0 || cert.PrivateKey == nil {
		return nil, errors.New("WORKER_AGENT_CLIENT_KEYPAIR_INVALID")
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return nil, errors.New("WORKER_AGENT_CLIENT_CERT_INVALID")
	}
	if time.Now().Before(leaf.NotBefore) || !time.Now().Before(leaf.NotAfter) || len(leaf.URIs) != 1 {
		return nil, errors.New("WORKER_AGENT_CLIENT_IDENTITY_INVALID")
	}
	u := leaf.URIs[0]
	if u.Scheme != "spiffe" || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "/workers/"+cfg.WorkerID || u.String() != ("spiffe://"+u.Host+"/workers/"+cfg.WorkerID) {
		return nil, errors.New("WORKER_AGENT_CLIENT_IDENTITY_INVALID")
	}
	intermediates := x509.NewCertPool()
	for _, raw := range cert.Certificate[1:] {
		parsed, err := x509.ParseCertificate(raw)
		if err != nil {
			return nil, errors.New("WORKER_AGENT_CLIENT_CERT_INVALID")
		}
		intermediates.AddCert(parsed)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
		return nil, errors.New("WORKER_AGENT_CLIENT_CERT_UNTRUSTED")
	}
	return &tls.Config{
		RootCAs:       roots,
		Certificates:  []tls.Certificate{cert},
		ServerName:    cfg.ServerName,
		MinVersion:    tls.VersionTLS12,
		Renegotiation: tls.RenegotiateNever,
	}, nil
}

// Dial creates a lazily-connected gRPC channel and opens the bidi stream. A
// TCP/TLS failure surfaces on the first Recv or on the dial context deadline;
// the Agent reconnect loop owns the retry schedule.
func (t *GRPCTransport) Dial(ctx context.Context) (Session, error) {
	if ctx == nil {
		return nil, errors.New("WORKER_AGENT_CONTEXT_REQUIRED")
	}
	tlsConfig, err := t.ClientTLSConfig()
	if err != nil {
		return nil, err
	}
	dialCtx, cancel := context.WithTimeout(ctx, t.cfg.DialTimeout)
	defer cancel()
	conn, err := grpc.DialContext(dialCtx, t.cfg.GatewayAddress,
		grpc.WithTransportCredentials(credentials.NewTLS(tlsConfig)), grpc.WithBlock(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxSendBytes), grpc.MaxCallSendMsgSize(maxSendBytes)),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: t.cfg.ReconnectBackoffInitial, Multiplier: 2, Jitter: 0.2, MaxDelay: t.cfg.ReconnectBackoffMax},
			MinConnectTimeout: t.cfg.DialTimeout,
		}),
	)
	if err != nil {
		return nil, errors.New("WORKER_AGENT_DIAL_FAILED")
	}
	stream, err := gw.NewAgentGatewayClient(conn).Connect(ctx)
	if err != nil {
		_ = conn.Close()
		return nil, errors.New("WORKER_AGENT_CONNECT_FAILED")
	}
	return &grpcSession{conn: conn, stream: stream}, nil
}

type grpcSession struct {
	conn   *grpc.ClientConn
	stream gw.AgentGateway_ConnectClient
	mu     sync.Mutex
	once   sync.Once
}

func (s *grpcSession) Send(frame *gw.WorkerFrame) error {
	if frame == nil {
		return errors.New("WORKER_AGENT_FRAME_REQUIRED")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stream.Send(frame)
}

func (s *grpcSession) Recv() (*gw.MasterFrame, error) { return s.stream.Recv() }

// RebindArchive uses the very same authenticated outbound connection as the
// admitted session. No new endpoint, insecure dial or inbound listener exists.
func (s *grpcSession) RebindArchive(ctx context.Context, request *recovery.RebindRequest) (*recovery.RebindResponse, error) {
	return recovery.NewArchiveRecoveryClient(s.conn).Rebind(ctx, request)
}

func (s *grpcSession) BindExecution(ctx context.Context, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	return controlv1.NewExecutionControlClient(s.conn).Bind(ctx, r)
}
func (s *grpcSession) ConfirmControl(ctx context.Context, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	return controlv1.NewExecutionControlClient(s.conn).Confirm(ctx, r)
}

func (s *grpcSession) Close() error {
	// Closing ClientConn must be able to interrupt a blocked Send. Never
	// acquire the send mutex first.
	var err error
	s.once.Do(func() { err = s.conn.Close() })
	return err
}
