package agent

import (
	"encoding/json"
	"errors"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

const (
	maxSpoolChunkBytes   = 64 << 10
	maxSpoolStreamBytes  = 1 << 20
	maxLiveStreamBytes   = 16 << 20
	maxSpoolChunks       = 2 * (maxSpoolStreamBytes / maxSpoolChunkBytes)
	journalVersion       = 3
	maxLiveRecords       = 2048
	journalResultReserve = 4 << 20
)

// outputMessages fixes chunk boundaries once, before the RESULT commit. Each
// frame has one record so replay/cropping never rewrites a batch's stable ID.
// Capture is still bounded in memory until the process has been reaped.
func outputMessages(base *v2.TaskEnvelope, result RunResult) ([]*v2.WorkerTaskMessage, error) {
	if err := spoolEnvelope(base); err != nil {
		return nil, err
	}
	if len(result.Stdout) > maxSpoolStreamBytes || len(result.Stderr) > maxSpoolStreamBytes {
		return nil, errors.New("WORKER_AGENT_OUTPUT_LIMIT")
	}
	var messages []*v2.WorkerTaskMessage
	for _, stream := range []struct {
		kind v2.StreamKind
		data []byte
	}{{v2.StreamKind_STDOUT, result.Stdout}, {v2.StreamKind_STDERR, result.Stderr}} {
		for offset, seq := 0, uint64(0); offset < len(stream.data); seq++ {
			end := offset + maxSpoolChunkBytes
			if end > len(stream.data) {
				end = len(stream.data)
			}
			batch := streamRecord(stream.kind, stream.data[offset:end])
			value := seq
			batch.Records[0].Seq = &value
			m, err := workerMessage(base, &v2.WorkerTaskMessage_DataBatch{DataBatch: batch})
			if err != nil {
				return nil, err
			}
			messages = append(messages, m)
			offset = end
		}
	}
	return messages, nil
}

func spoolEnvelope(base *v2.TaskEnvelope) error {
	if base == nil {
		return errors.New("WORKER_AGENT_ENVELOPE_INVALID")
	}
	// Bound metadata expansion as well as data: up to 32 frames are retained.
	envelope := proto.Clone(base).(*v2.TaskEnvelope)
	envelope.LeaseToken = ""
	if proto.Size(envelope)+32 > 4096 {
		return errors.New("WORKER_JOURNAL_ENVELOPE_LIMIT")
	}
	return nil
}

// ackPrefix checks an explicit boundary against all original records including
// cropped metadata. It never accepts a maximum seq across a hole/unsent block.
func ackPrefix(data []journalData, ack *v2.DurableAck) ([]int, error) {
	if ack == nil || unknown(ack) || ack.AckThrough == nil || (ack.Stream != v2.StreamKind_STDOUT && ack.Stream != v2.StreamKind_STDERR && ack.Stream != v2.StreamKind_EVENT) {
		return nil, errors.New("WORKER_AGENT_ACK_INVALID")
	}
	var indices []int
	var expected uint64
	var highest *uint64
	boundary := ""
	for i, d := range data {
		m, err := decodeJournalFrame(d.Wire)
		if err != nil {
			return nil, err
		}
		b := m.GetDataBatch()
		if b == nil || len(b.Records) != 1 {
			return nil, errors.New("WORKER_JOURNAL_CORRUPT")
		}
		if b.Stream != ack.Stream {
			continue
		}
		r := b.Records[0]
		if r == nil || r.Seq == nil || *r.Seq != expected {
			return nil, errors.New("WORKER_AGENT_ACK_GAP")
		}
		expected++
		if d.Acked {
			value := *r.Seq
			highest = &value
		}
		if *r.Seq <= *ack.AckThrough {
			if !d.Sent {
				return nil, errors.New("WORKER_AGENT_ACK_CONFLICT")
			}
			indices = append(indices, i)
			if *r.Seq == *ack.AckThrough {
				boundary = r.Sha256
			}
		}
	}
	if highest != nil && *ack.AckThrough < *highest {
		return nil, errors.New("WORKER_AGENT_ACK_REGRESSION")
	}
	if len(indices) == 0 || boundary == "" || boundary != ack.BoundarySha256 {
		return nil, errors.New("WORKER_AGENT_ACK_CONFLICT")
	}
	return indices, nil
}

func journalFits(image journalImage, serializedBytes int) bool {
	reserved := 0
	for _, r := range image.Records {
		if r.Phase == "ADMITTED" || r.Phase == "EXECUTING" {
			// The allowance is a complete record budget, not an extra 4MiB
			// charged again after Started is persisted. Otherwise a full image
			// could pass pre-spawn and fail its first small Started mutation.
			raw, err := json.Marshal(r)
			if err != nil || len(raw) > journalResultReserve {
				return false
			}
			reserved += journalResultReserve - len(raw)
		}
	}
	return serializedBytes <= journalLimit && reserved <= journalLimit-serializedBytes
}
