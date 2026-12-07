package agent

import (
	"context"
	"errors"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

type liveOutput struct {
	ctx    context.Context
	item   *attempt
	stream v2.StreamKind
	data   []byte
	done   chan error
}

func (j *Journal) appendLive(ctx context.Context, base *v2.TaskEnvelope, kind v2.StreamKind, data []byte) (*v2.WorkerTaskMessage, error) {
	if base == nil || (kind != v2.StreamKind_STDOUT && kind != v2.StreamKind_STDERR && kind != v2.StreamKind_EVENT) || len(data) == 0 || len(data) > maxSpoolChunkBytes {
		return nil, errors.New("WORKER_LIVE_RECORD_INVALID")
	}
	if err := spoolEnvelope(base); err != nil {
		return nil, err
	}
	var message *v2.WorkerTaskMessage
	err := j.change(ctx, base.DispatchId, func(r *journalRecord) error {
		if r.Phase != "EXECUTING" || len(r.Started) == 0 || !recordBinding(*r, base) {
			return errors.New("WORKER_LIVE_STATE_INVALID")
		}
		if len(r.Data) > 0 && !r.Live {
			return errors.New("WORKER_LIVE_STATE_INVALID")
		}
		streamName, _ := streamKindName(kind)
		var seq, uncompacted uint64
		total := int64(len(data))
		if wm, ok := r.Compacted[streamName]; ok {
			seq = wm.AckedCount
			total += wm.AckedBytes
		}
		for _, d := range r.Data {
			m, err := decodeJournalFrame(d.Wire)
			if err != nil {
				return err
			}
			if m.GetDataBatch().Stream == kind {
				seq++
				uncompacted++
				total += int64(d.Bytes)
			}
		}
		if total > j.maxLiveBytes() || seq >= j.maxLiveStreamChunks() || uncompacted >= maxLiveRecords/2 || len(r.Data) >= maxLiveRecords {
			return errors.New("WORKER_LIVE_QUOTA")
		}
		var batch *v2.DataBatch
		if kind == v2.StreamKind_EVENT {
			eventID, err := eventRecordID(data, base, seq)
			if err != nil {
				return err
			}
			batch = streamEventRecord(data, eventID, seq)
		} else {
			batch = streamRecord(kind, data)
			batch.Records[0].Seq = proto.Uint64(seq)
		}
		var err error
		message, err = workerMessage(base, &v2.WorkerTaskMessage_DataBatch{DataBatch: batch})
		if err != nil {
			return err
		}
		r.Live, r.Chunked = true, true
		r.Data = append(r.Data, journalData{Wire: redactedWire(message), Bytes: len(data)})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return message, nil
}

func (j *Journal) finishLive(ctx context.Context, id string, terminal *v2.WorkerTaskMessage) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "EXECUTING" || terminal == nil || terminal.GetTerminalReport() == nil || !recordBinding(*r, terminal.Envelope) {
			return errors.New("WORKER_LIVE_STATE_INVALID")
		}
		// A known pre-spawn failure has no Started and no live chunks.
		// Persist it as a non-live RESULT so the journal remains valid on
		// reopen; enabling streaming must not prevent failure convergence.
		r.Live, r.Chunked = len(r.Started) > 0, true
		r.Phase = "RESULT"
		r.Terminal = redactedWire(terminal)
		return nil
	})
}

func (a *Agent) persistLiveExecution(ctx context.Context, item *attempt, result RunResult) (*v2.WorkerTaskMessage, error) {
	if err := validateRunResult(result); err != nil {
		return nil, err
	}
	if len(result.Stdout) > 0 || len(result.Stderr) > 0 {
		return nil, errors.New("WORKER_LIVE_RESULT_DUPLICATES_OUTPUT")
	}
	if result.Status == v2.TerminalStatus_SUCCEEDED && !item.startedLocally.Load() {
		return nil, errors.New("WORKER_AGENT_START_REQUIRED")
	}
	terminal, err := workerMessage(item.offer.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: result.Status, ExitCode: result.ExitCode, Failure: result.Failure}})
	if err != nil {
		return nil, err
	}
	if err = a.journal.finishLive(ctx, item.offer.Envelope.DispatchId, terminal); err != nil {
		return nil, err
	}
	return terminal, nil
}
