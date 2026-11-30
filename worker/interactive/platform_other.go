//go:build !windows

package interactive

import (
	"context"
	"os"
)

// This build target exists so the package and its entry point compile (and
// are testable) on Linux. The Interactive Runner is a Windows desktop-session
// component: there is deliberately no Linux implementation of session
// enumeration, cross-session launch, or the local named pipe contract.

func currentIdentity() (string, uint32, error) { return "", 0, ErrUnsupportedPlatform }

func enumerateSessions() ([]SessionInfo, error) { return nil, ErrUnsupportedPlatform }

func currentPID() uint32 { return uint32(os.Getpid()) }

// equalSIDStrings has no non-Windows meaning: SIDs are never equal here, so
// every caller policy fails closed.
func equalSIDStrings(a, b string) bool { return false }

// pipeServer is unavailable off Windows. newPipeServer fails closed instead
// of deferring a nil-deref to the first Accept call.
type pipeServer struct{ cfg RunnerConfig }

func newPipeServer(cfg RunnerConfig) (*pipeServer, error) {
	_ = cfg
	return nil, ErrUnsupportedPlatform
}

func (p *pipeServer) Accept(context.Context) (transportConn, CallerIdentity, error) {
	return nil, CallerIdentity{}, ErrUnsupportedPlatform
}

func (p *pipeServer) Close() error { return nil }

func dialFuncFor(ClientConfig) func(context.Context) (transportConn, uint32, error) {
	return func(context.Context) (transportConn, uint32, error) { return nil, 0, ErrUnsupportedPlatform }
}
