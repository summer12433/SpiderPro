package postgres

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"testing"
	"time"

	"crawler-platform/contracts/gateway/identity"
	"crawler-platform/contracts/gateway/server"
	v2 "crawler-platform/contracts/gen/agent/v2"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Existing superuser credentials are only the owned fixture's bootstrap. Every
// application statement on this pool executes under the NOLOGIN service role.
func rolePool(t *testing.T, f *fixture, role string) *pgxpool.Pool {
	t.Helper()
	if role != "crawler_gateway" && role != "crawler_relay" {
		t.Fatal("test role not allowlisted")
	}
	config := f.pool.Config().Copy()
	config.ConnConfig.RuntimeParams["role"] = role
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	if err != nil {
		t.Fatal("role pool failed")
	}
	t.Cleanup(pool.Close)
	var current string
	if err := pool.QueryRow(context.Background(), "SELECT current_user").Scan(&current); err != nil || current != role {
		t.Fatal("service role not active")
	}
	return pool
}

func TestNativeServiceRolesRunActualGatewayAndRelay(t *testing.T) {
	f := native(t)
	offer := f.assignment(t, "service-role-positive")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := rolePool(t, f, "crawler_gateway")
	backend, err := New(pool, f.source, func(_ context.Context, body []byte, _ *v2.TaskEnvelope) error {
		if !json.Valid(body) {
			return fail("FIXTURE_INVALID")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	id, _ := uuid()
	if err := backend.RecordHello(ctx, f.principal, id, server.ProtocolVersion); err != nil {
		t.Fatalf("service Hello: %v", err)
	}
	auth, _ := identity.NewAuthenticator(f.principal.TrustDomain, map[string][]string{})
	if err := backend.RefreshAuthenticator(ctx, auth); err != nil {
		t.Fatalf("service refresh: %v", err)
	}
	leaf, err := identityPrincipalState(f.client)
	if err != nil {
		t.Fatal("synthetic client certificate invalid")
	}
	if _, err := auth.AuthenticateTLSState(leaf); err != nil {
		t.Fatal("committed PG pins not installed")
	}
	f.source.queue <- offer.Envelope.DispatchId
	if _, err := backend.NextOffer(ctx, f.principal); err != nil {
		t.Fatalf("service offer: %v", err)
	}
	accepted := acceptedMessage(offer)
	if result, err := backend.Accept(ctx, f.principal, accepted); err != nil || result != server.Accepted {
		t.Fatalf("service accept=%d err=%v", result, err)
	}
	if result, err := backend.Accept(ctx, f.principal, accepted); err != nil || result != server.Duplicate {
		t.Fatalf("service duplicate=%d err=%v", result, err)
	}
	store, _ := NewRelayStore(rolePool(t, f, "crawler_relay"))
	messages, err := store.Claim(ctx, 256, 30*time.Second)
	if err != nil || len(messages) == 0 {
		t.Fatalf("service claim count=%d err=%v", len(messages), err)
	}
	found := false
	for _, message := range messages {
		if message.DispatchID == offer.Envelope.DispatchId {
			found = true
		}
		if ok, err := store.MarkPublished(ctx, message.DispatchID, message.ClaimID); err != nil || !ok {
			t.Fatalf("service mark=%v err=%v", ok, err)
		}
	}
	if !found {
		t.Fatal("target dispatch missing from relay")
	}
	if _, err := pool.Exec(ctx, `UPDATE crawler.workers SET status='DISABLED' WHERE worker_id=$1`, f.principal.WorkerID); err == nil {
		t.Fatal("gateway can disable worker")
	}
	var canExecute, canSelect bool
	if err := pool.QueryRow(ctx, `SELECT
 has_function_privilege('crawler_gateway','crawler.mark_worker_heartbeat(text,uuid,bigint)','EXECUTE'),
 has_table_privilege('crawler_gateway','crawler.worker_presence','SELECT')`).Scan(&canExecute, &canSelect); err != nil || !canExecute || canSelect {
		t.Fatalf("presence privilege boundary execute=%v select=%v err=%v", canExecute, canSelect, err)
	}
	if _, err := f.pool.Exec(ctx, `UPDATE crawler.worker_certificates SET revoked_at=clock_timestamp() WHERE certificate_sha256=$1`, f.principal.CertificateSHA256); err != nil {
		t.Fatal("fixture revoke failed")
	}
	if err := backend.RefreshAuthenticator(ctx, auth); err != nil {
		t.Fatal("refresh revocation failed")
	}
	if _, err := auth.AuthenticateTLSState(leaf); err == nil {
		t.Fatal("revocation snapshot retained old pin")
	}
	relay := rolePool(t, f, "crawler_relay")
	var relayExec, gatewayExec, relayView bool
	if err := relay.QueryRow(ctx, `SELECT
 has_function_privilege('crawler_relay','crawler.purge_stale_outbox_claims(integer)','EXECUTE'),
 has_function_privilege('crawler_gateway','crawler.purge_stale_outbox_claims(integer)','EXECUTE'),
 has_table_privilege('crawler_relay','crawler.dispatch_replacement_candidates','SELECT')`).Scan(&relayExec, &gatewayExec, &relayView); err != nil || !relayExec || gatewayExec || relayView {
		t.Fatalf("reconcile privilege boundary relay_exec=%v gateway_exec=%v relay_view=%v err=%v", relayExec, gatewayExec, relayView, err)
	}
}

func identityPrincipalState(client tls.Certificate) (tls.ConnectionState, error) {
	leaf, err := x509.ParseCertificate(client.Certificate[0])
	return tls.ConnectionState{HandshakeComplete: true, NegotiatedProtocol: "h2", VerifiedChains: [][]*x509.Certificate{{leaf}}}, err
}
