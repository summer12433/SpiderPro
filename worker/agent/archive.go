package agent

import (
	"context"
	"encoding/hex"
	"errors"
	"sort"

	v2 "crawler-platform/contracts/gen/agent/v2"
	recovery "crawler-platform/contracts/gen/recovery/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// ArchiveRebinder is an optional, forward-versioned surface on an authenticated
// session. A response is not an Offer and must never enter the executor.
type ArchiveRebinder interface {
	RebindArchive(context.Context, *recovery.RebindRequest) (*recovery.RebindResponse, error)
}

type archiveResult struct {
	request  *recovery.RebindRequest
	response *recovery.RebindResponse
}

func (j *Journal) archiveRequests(ctx context.Context) ([]*recovery.RebindRequest, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(ctx); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(j.image.Records))
	for id := range j.image.Records {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	var out []*recovery.RebindRequest
	for _, id := range ids {
		r := j.image.Records[id]
		if r.Phase != "RESULT" {
			continue
		}
		pending := !r.TerminalAck
		for _, d := range r.Data {
			pending = pending || !d.Acked
		}
		if !pending {
			continue
		}
		m, err := decodeJournalFrame(r.Terminal)
		if err != nil {
			return nil, err
		}
		e := m.Envelope
		out = append(out, &recovery.RebindRequest{WorkerId: e.WorkerId, RunId: e.RunId, AttemptId: e.AttemptId,
			DispatchId: id, FencingGeneration: e.GetFencingGeneration(), TokenSha256: r.TokenHash, TerminalMessageId: e.MessageId})
	}
	return out, nil
}

func (a *Agent) archiveResults(ctx context.Context, session Session) (<-chan archiveResult, error) {
	client, ok := session.(ArchiveRebinder)
	if a.journal == nil || !ok {
		return nil, nil
	}
	requests, err := a.journal.archiveRequests(ctx)
	if err != nil || len(requests) == 0 {
		return nil, err
	}
	out := make(chan archiveResult, 1)
	go func() {
		defer close(out)
		// At most 64 records, one outstanding RPC, one bounded sweep per
		// connection. No timer-driven unbounded retry or full-server scan.
		sweep, stop := context.WithTimeout(ctx, a.cfg.RecvTimeout)
		defer stop()
		for _, request := range requests {
			call, cancel := context.WithTimeout(sweep, a.cfg.DialTimeout)
			response, err := client.RebindArchive(call, request)
			cancel()
			if err != nil {
				// A still-active attempt is not archive-eligible. Keep every
				// spool byte; the ordinary live Offer may recover that result.
				// Expired/denied archives also remain for explicit remediation.
				if status.Code(err) == codes.FailedPrecondition || status.Code(err) == codes.PermissionDenied || status.Code(err) == codes.NotFound {
					continue
				}
				// Old servers and temporary network failures must not become
				// destructive ACKs, nor prevent normal live offer recovery.
				return
			}
			select {
			case out <- archiveResult{request: request, response: response}:
			case <-sweep.Done():
				return
			}
		}
	}()
	return out, nil
}

func (a *Agent) bindArchive(ctx context.Context, request *recovery.RebindRequest, response *recovery.RebindResponse) (*attempt, error) {
	if request == nil || response == nil || unknown(response) || proto.Size(response) > 16*1024 || response.Envelope == nil || response.TerminalCommitted == nil ||
		validateEnvelope(response.Envelope, a.cfg.WorkerID) != nil || unknown(response.TerminalCommitted) {
		return nil, errors.New("WORKER_ARCHIVE_RESPONSE_INVALID")
	}
	e := response.Envelope
	if e.RunId != request.RunId || e.AttemptId != request.AttemptId || e.DispatchId != request.DispatchId ||
		e.WorkerId != request.WorkerId || e.GetFencingGeneration() != request.FencingGeneration || tokenHash(e.LeaseToken) != request.TokenSha256 {
		return nil, errors.New("WORKER_ARCHIVE_ASSIGNMENT_MISMATCH")
	}
	// Authoritative terminal commit proves the original report reached PG even
	// if the process crashed between Send and the local sent-marker commit.
	if err := a.journal.change(ctx, e.DispatchId, func(r *journalRecord) error {
		if r.Phase != "RESULT" || !recordBinding(*r, e) {
			return errors.New("WORKER_ARCHIVE_RESULT_REQUIRED")
		}
		m, err := decodeJournalFrame(r.Terminal)
		if err != nil {
			return err
		}
		ack := response.TerminalCommitted
		if m.Envelope.MessageId != request.TerminalMessageId || ack.ReportMessageId != m.Envelope.MessageId || ack.Status != m.GetTerminalReport().Status {
			return errors.New("WORKER_ARCHIVE_TERMINAL_MISMATCH")
		}
		r.TerminalSent, r.TerminalAck = true, true
		return nil
	}); err != nil {
		return nil, err
	}
	r, _, err := a.journal.record(ctx, e.DispatchId)
	if err != nil {
		return nil, err
	}
	accepted, err := hydrated(r.Accepted, e.LeaseToken)
	if err != nil {
		return nil, err
	}
	terminal, err := hydrated(r.Terminal, e.LeaseToken)
	if err != nil {
		return nil, err
	}
	var digest [32]byte
	hash, _ := hex.DecodeString(r.Digest)
	copy(digest[:], hash)
	// Deliberately no TaskOffer body/payload. This attempt can only receive
	// archive ACKs and replay DataBatch; no Accepted/Started/Terminal emission.
	return &attempt{offer: &v2.MasterTaskMessage{Envelope: proto.Clone(e).(*v2.TaskEnvelope)}, digest: digest,
		accepted: accepted, terminal: terminal, phase: "COMMITTED"}, nil
}
