package controlplane

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	maxLocalControlFrame       = 16 * 1024
	localControlIODeadline     = 15 * time.Second
	maxConcurrentLocalHandlers = 32
)

type localCancelRequest struct {
	Method     string `json:"method"`
	DispatchID string `json:"dispatch_id"`
	ReasonCode string `json:"reason_code"`
}

type localControlResponse struct {
	OK   bool   `json:"ok"`
	Code string `json:"code,omitempty"`
}

// LocalServer is a Linux-only management transport. It authenticates the
// peer at the socket boundary and delegates only durable cancellation to the
// control-plane service; it is not an HTTP or UI endpoint.
type LocalServer struct {
	service   *Service
	socket    string
	policy    OperatorPolicy
	listener  net.Listener
	closeOnce sync.Once
	done      chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	sem       chan struct{}
	wg        sync.WaitGroup
}

func NewLocalServer(service *Service, socket string, policy OperatorPolicy) (*LocalServer, error) {
	if service == nil || strings.TrimSpace(socket) == "" || !filepath.IsAbs(socket) {
		return nil, errors.New("CONTROL_LOCAL_CONFIG_INVALID")
	}
	if runtime.GOOS != "linux" {
		return nil, errors.New("CONTROL_LOCAL_UNSUPPORTED_PLATFORM")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &LocalServer{
		service: service,
		socket:  socket,
		policy:  policy,
		done:    make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
		sem:     make(chan struct{}, maxConcurrentLocalHandlers),
	}, nil
}

const controlSocketProbeTimeout = 500 * time.Millisecond

func prepareControlSocket(
	socketPath string,
	lstat func(string) (os.FileInfo, error),
	dial func(string, time.Duration) (net.Conn, error),
	refused func(error) bool,
	remove func(string) error,
) error {
	info, err := lstat(socketPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return errors.New("CONTROL_LOCAL_SOCKET_INVALID")
	}
	if info.Mode()&os.ModeSocket == 0 {
		return errors.New("CONTROL_LOCAL_SOCKET_OCCUPIED")
	}
	conn, dialErr := dial(socketPath, controlSocketProbeTimeout)
	if dialErr == nil {
		_ = conn.Close()
		return errors.New("CONTROL_LOCAL_SOCKET_OCCUPIED")
	}
	if !refused(dialErr) {
		return errors.New("CONTROL_LOCAL_SOCKET_OCCUPIED")
	}
	if rmErr := remove(socketPath); rmErr != nil && !os.IsNotExist(rmErr) {
		return errors.New("CONTROL_LOCAL_SOCKET_OCCUPIED")
	}
	return nil
}

func (s *LocalServer) Start() error {
	if s == nil || s.service == nil || runtime.GOOS != "linux" {
		return errors.New("CONTROL_LOCAL_UNSUPPORTED_PLATFORM")
	}
	if err := prepareControlSocket(
		s.socket,
		os.Lstat,
		func(path string, timeout time.Duration) (net.Conn, error) {
			return net.DialTimeout("unix", path, timeout)
		},
		isConnRefused,
		os.Remove,
	); err != nil {
		return err
	}
	listener, err := net.Listen("unix", s.socket)
	if err != nil {
		return errors.New("CONTROL_LOCAL_LISTEN_FAILED")
	}
	if err := os.Chmod(s.socket, 0o600); err != nil {
		_ = listener.Close()
		_ = os.Remove(s.socket)
		return errors.New("CONTROL_LOCAL_SOCKET_PERMISSIONS")
	}
	s.listener = listener
	go s.acceptLoop()
	return nil
}

func (s *LocalServer) acceptLoop() {
	defer close(s.done)
	baseCtx := s.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	sem := s.sem
	if sem == nil {
		sem = make(chan struct{}, maxConcurrentLocalHandlers)
	}
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}
		select {
		case <-baseCtx.Done():
			_ = conn.Close()
			return
		case sem <- struct{}{}:
		default:
			_ = conn.SetDeadline(time.Now().Add(time.Second))
			writeLocalResponse(conn, localControlResponse{Code: "CONTROL_LOCAL_SERVER_BUSY"})
			_ = conn.Close()
			continue
		}
		s.wg.Add(1)
		go func(c net.Conn) {
			defer func() {
				<-sem
				s.wg.Done()
			}()
			s.handle(c)
		}(conn)
	}
}

func (s *LocalServer) handle(conn net.Conn) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(localControlIODeadline))
	baseCtx := s.ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	handlerDone := make(chan struct{})
	defer close(handlerDone)
	go func() {
		select {
		case <-baseCtx.Done():
			_ = conn.SetDeadline(time.Now())
		case <-handlerDone:
		}
	}()
	credentials, err := peerCredentials(conn)
	if err != nil {
		writeLocalResponse(conn, localControlResponse{Code: "CONTROL_LOCAL_PEER_CREDENTIALS"})
		return
	}
	principal, err := s.policy.Principal(credentials)
	if err != nil {
		writeLocalResponse(conn, localControlResponse{Code: stableOperatorError(err)})
		return
	}
	reader := bufio.NewReader(io.LimitReader(conn, maxLocalControlFrame))
	decoder := json.NewDecoder(reader)
	decoder.DisallowUnknownFields()
	var request localCancelRequest
	if err := decoder.Decode(&request); err != nil || request.Method != "request_cancel" {
		writeLocalResponse(conn, localControlResponse{Code: "CONTROL_LOCAL_REQUEST_INVALID"})
		return
	}
	ctx, cancel := context.WithTimeout(baseCtx, localControlIODeadline)
	err = s.service.RequestCancelOperator(ctx, principal, request.DispatchID, request.ReasonCode)
	cancel()
	if err != nil {
		writeLocalResponse(conn, localControlResponse{Code: stableOperatorError(err)})
		return
	}
	writeLocalResponse(conn, localControlResponse{OK: true})
}

func writeLocalResponse(conn net.Conn, response localControlResponse) {
	_ = json.NewEncoder(conn).Encode(response)
}

func (s *LocalServer) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		if s.listener != nil {
			_ = s.listener.Close()
			<-s.done
			s.wg.Wait()
			_ = os.Remove(s.socket)
		}
	})
	return nil
}
