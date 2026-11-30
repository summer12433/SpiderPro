package daemon

import (
	"context"
	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	controlv1 "crawler-platform/contracts/gen/control/v1"
)

func (b *recoveryBackend) BindExecution(ctx context.Context, p identity.Principal, r *controlv1.BindRequest) (*controlv1.BindResponse, error) {
	inner, ok := b.Backend.(server.ExecutionControlBackend)
	if !ok {
		return nil, fail("GATEWAY_DAEMON_CONTROL_BACKEND_REQUIRED")
	}
	return inner.BindExecution(ctx, p, r)
}
func (b *recoveryBackend) ConfirmControl(ctx context.Context, p identity.Principal, r *controlv1.ControlReceipt) (*controlv1.ControlCommitted, error) {
	inner, ok := b.Backend.(server.ExecutionControlBackend)
	if !ok {
		return nil, fail("GATEWAY_DAEMON_CONTROL_BACKEND_REQUIRED")
	}
	return inner.ConfirmControl(ctx, p, r)
}
