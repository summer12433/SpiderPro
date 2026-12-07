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
	maxLiveStreamBytes   = 512 << 20
	maxSpoolChunks       = 2 * (maxSpoolStreamBytes / maxSpoolChunkBytes)
	journalVersion       = 3
	maxLiveRecords       = 2048
	maxLiveStreamRecords = 131072
	liveAckRetainWindow        = 16
	journalResultReserve       = 4 << 20
	journalLiveStartReserve    = 64 << 10
	journalLiveTerminalReserve = 32 << 10
)

type streamWatermark struct {
	AckedCount  uint64 `json:"acked_count"`
	BoundarySha string `json:"boundary_sha256"`
	AckedBytes  int64  `json:"acked_bytes"`
}

func streamKindName(kind v2.StreamKind) (string, bool) {
	switch kind {
	case v2.StreamKind_STDOUT:
		return "STDOUT", true
	case v2.StreamKind_STDERR:
		return "STDERR", true
	case v2.StreamKind_EVENT:
		return "EVENT", true
	default:
		return "", false
	}
}

func parseStreamKindName(name string) (v2.StreamKind, bool) {
	switch name {
	case "STDOUT":
		return v2.StreamKind_STDOUT, true
	case "STDERR":
		return v2.StreamKind_STDERR, true
	case "EVENT":
		return v2.StreamKind_EVENT, true
	default:
		return v2.StreamKind(0), false
	}
}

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
	indices, _, err := ackPrefixWithWatermarks(data, nil, ack)
	return indices, err
}

func ackPrefixWithWatermarks(data []journalData, compacted map[string]streamWatermark, ack *v2.DurableAck) ([]int, bool, error) {
	if ack == nil || unknown(ack) || ack.AckThrough == nil || (ack.Stream != v2.StreamKind_STDOUT && ack.Stream != v2.StreamKind_STDERR && ack.Stream != v2.StreamKind_EVENT) {
		return nil, false, errors.New("WORKER_AGENT_ACK_INVALID")
	}
	var indices []int
	var expected uint64
	var highest *uint64
	var hasWatermark bool
	var wm streamWatermark
	if compacted != nil {
		if streamName, ok := streamKindName(ack.Stream); ok {
			if w, exists := compacted[streamName]; exists && w.AckedCount > 0 {
				hasWatermark = true
				wm = w
				expected = w.AckedCount
				last := w.AckedCount - 1
				highest = &last
			}
		}
	}
	boundary := ""
	for i, d := range data {
		m, err := decodeJournalFrame(d.Wire)
		if err != nil {
			return nil, false, err
		}
		b := m.GetDataBatch()
		if b == nil || len(b.Records) != 1 {
			return nil, false, errors.New("WORKER_JOURNAL_CORRUPT")
		}
		if b.Stream != ack.Stream {
			continue
		}
		r := b.Records[0]
		if r == nil || r.Seq == nil || *r.Seq != expected {
			return nil, false, errors.New("WORKER_AGENT_ACK_GAP")
		}
		expected++
		if d.Acked {
			value := *r.Seq
			highest = &value
		}
		if *r.Seq <= *ack.AckThrough {
			if !d.Sent {
				return nil, false, errors.New("WORKER_AGENT_ACK_CONFLICT")
			}
			indices = append(indices, i)
			if *r.Seq == *ack.AckThrough {
				boundary = r.Sha256
			}
		}
	}
	if highest != nil && *ack.AckThrough < *highest {
		return nil, false, errors.New("WORKER_AGENT_ACK_REGRESSION")
	}
	if hasWatermark && *ack.AckThrough == wm.AckedCount-1 {
		if ack.BoundarySha256 != wm.BoundarySha {
			return nil, false, errors.New("WORKER_AGENT_ACK_CONFLICT")
		}
		return nil, true, nil
	}
	if len(indices) == 0 || boundary == "" || boundary != ack.BoundarySha256 {
		return nil, false, errors.New("WORKER_AGENT_ACK_CONFLICT")
	}
	return indices, false, nil
}

func journalFits(image journalImage, serializedBytes int) bool {
	return journalFitsForMode(image, serializedBytes, false)
}

func journalFitsForMode(image journalImage, serializedBytes int, streaming bool) bool {
	reserved := 0
	for _, r := range image.Records {
		if r.Phase != "ADMITTED" && r.Phase != "EXECUTING" {
			continue
		}
		if r.Live || streaming {
			// Live-streaming attempts persist output incrementally via appendLive
			// and crop/compact via DurableAck; they never dump a 4 MiB RESULT
			// payload in one write. Reserve only bounded headroom for Started and
			// TerminalReport so up to maxAllowedConcurrent (16) streaming tasks
			// and >4 MiB in-flight buffers during brief ACK lag fit cleanly.
			if len(r.Started) == 0 {
				reserved += journalLiveStartReserve
			} else {
				reserved += journalLiveTerminalReserve
			}
			continue
		}
		// The allowance is a complete record budget, not an extra 4MiB
		// charged again after Started is persisted. Otherwise a full image
		// could pass pre-spawn and fail its first small Started mutation.
		raw, err := json.Marshal(r)
		if err != nil || len(raw) > journalResultReserve {
			return false
		}
		reserved += journalResultReserve - len(raw)
	}
	return serializedBytes <= journalLimit && reserved <= journalLimit-serializedBytes
}
