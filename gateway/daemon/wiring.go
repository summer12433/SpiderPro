package daemon

import (
	"context"
	"time"

	"crawler-platform/contracts/gateway/identity"
	redisstream "crawler-platform/contracts/gateway/redis"
)

// Graph is the local, connection-free assembly plan. Pools and Redis clients
// stay caller-owned; this slice only checks that source and relay share one
// explicit stream/group contract and records the role split.
type Graph struct {
	Plan          Plan
	Authenticator *identity.Authenticator
	Refresh       *RefreshLoop
	Source        SourcePlan
	Relay         RelayPlan
}

type SourcePlan struct {
	StreamName  string
	Group       string
	Consumer    string
	Block       time.Duration
	MinIdle     time.Duration
	Count       int
	WorkerRoute string
}

type RelayPlan struct {
	StreamName string
	Batch      int
	Lease      time.Duration
	Role       string
}

type AssembleInput struct {
	Config        Config
	Authenticator *identity.Authenticator
	Redis         redisstream.Client
	Now           func() time.Time
}

// Assemble validates config and builds the refresh lifecycle. It does not
// dial PostgreSQL, construct a go-redis client, bind a socket, or call Redis.
func Assemble(_ context.Context, in AssembleInput) (*Graph, error) {
	plan, err := in.Config.Plan()
	if err != nil {
		return nil, err
	}
	if in.Redis == nil {
		return nil, fail("GATEWAY_DAEMON_REDIS_CLIENT_REQUIRED")
	}
	auth := in.Authenticator
	if auth == nil {
		auth, err = identity.NewAuthenticator(plan.TrustDomain, map[string][]string{})
		if err != nil {
			return nil, err
		}
	}
	if auth.TrustDomain() != plan.TrustDomain {
		return nil, fail("GATEWAY_DAEMON_TRUST_DOMAIN_MISMATCH")
	}
	refresh, err := NewRefreshLoop(disabledRefresher{}, auth, plan.RefreshInterval, plan.RefreshFailLimit, in.Now)
	if err != nil {
		return nil, err
	}
	return &Graph{
		Plan:          plan,
		Authenticator: auth,
		Refresh:       refresh,
		Source: SourcePlan{
			StreamName:  plan.StreamName,
			Group:       plan.ConsumerGroup,
			Consumer:    plan.ConsumerName,
			Block:       plan.SourceBlock,
			MinIdle:     plan.SourceMinIdle,
			Count:       1,
			WorkerRoute: plan.StreamName + ":<worker_id>",
		},
		Relay: RelayPlan{
			StreamName: plan.StreamName,
			Batch:      plan.RelayBatch,
			Lease:      plan.RelayLease,
			Role:       plan.RelayRole,
		},
	}, nil
}

// disabledRefresher keeps assembly from pretending a PG refresh happened.
// Callers replace the loop with one backed by postgres.Backend before Start.
type disabledRefresher struct{}

func (disabledRefresher) RefreshAuthenticator(context.Context, *identity.Authenticator) error {
	return fail("GATEWAY_DAEMON_REFRESH_BACKEND_REQUIRED")
}

// SourceAndRelayAgreement is the guard against wiring the publisher and the
// consumer to different streams or letting the normal read path batch entries.
func SourceAndRelayAgreement(source SourcePlan, relay RelayPlan) error {
	if source.StreamName == "" || source.StreamName != relay.StreamName {
		return fail("GATEWAY_DAEMON_STREAM_MISMATCH")
	}
	if source.Group == "" || source.Consumer == "" || source.Count != 1 {
		return fail("GATEWAY_DAEMON_SOURCE_GUARD_INVALID")
	}
	if relay.Batch < 1 || relay.Batch > 256 || relay.Role != "crawler_relay" {
		return fail("GATEWAY_DAEMON_RELAY_GUARD_INVALID")
	}
	if source.WorkerRoute != source.StreamName+":<worker_id>" {
		return fail("GATEWAY_DAEMON_WORKER_ROUTE_INVALID")
	}
	return nil
}
