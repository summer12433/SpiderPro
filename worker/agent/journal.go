package agent

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	v2 "crawler-platform/contracts/gen/agent/v2"
	"google.golang.org/protobuf/proto"
)

const journalLimit = 24 << 20

var errEffectUnknown = errors.New("WORKER_AGENT_EFFECT_UNKNOWN")

// Journal stores no Offer payload, environment, lease token or TLS material.
// Only redacted protocol frames and task output are durable. Open holds an
// exclusive OS lock for the complete lifetime of the Worker process.
type Journal struct {
	mu                    sync.Mutex
	path                  string
	image                 journalImage
	unlock                func() error
	closed, poisoned      bool
	persist               func(string, []byte) error
	streaming             bool
	liveStreamByteLimit   int64
	liveStreamRecordLimit uint64
}

// SetStreaming switches journal reserve accounting between live-streaming mode
// (bounded per-attempt terminal reserve; output compacts via DurableAck) and
// buffered mode (4 MiB per-attempt result reserve).
func (j *Journal) SetStreaming(enabled bool) {
	if j == nil {
		return
	}
	j.mu.Lock()
	j.streaming = enabled
	j.mu.Unlock()
}

func (j *Journal) fits(image journalImage, serializedBytes int) bool {
	return journalFitsForMode(image, serializedBytes, j != nil && j.streaming)
}

func (j *Journal) maxLiveBytes() int64 {
	if j != nil && j.liveStreamByteLimit > 0 {
		return j.liveStreamByteLimit
	}
	return maxLiveStreamBytes
}

func (j *Journal) maxLiveStreamChunks() uint64 {
	if j != nil && j.liveStreamRecordLimit > 0 {
		return j.liveStreamRecordLimit
	}
	return maxLiveStreamRecords
}
type journalImage struct {
	Version int                      `json:"version"`
	Worker  string                   `json:"worker"`
	Records map[string]journalRecord `json:"records"`
}
type journalRecord struct {
	Digest       string                     `json:"offer_digest"`
	TokenHash    string                     `json:"token_hash"`
	Phase        string                     `json:"phase"` // ADMITTED, EXECUTING (ambiguous), RESULT
	Accepted     []byte                     `json:"accepted"`
	Started      []byte                     `json:"started,omitempty"`
	Data         []journalData              `json:"data,omitempty"`
	Compacted    map[string]streamWatermark `json:"compacted,omitempty"`
	Terminal     []byte                     `json:"terminal,omitempty"`
	TerminalSent bool                       `json:"terminal_sent,omitempty"`
	TerminalAck  bool                       `json:"terminal_ack,omitempty"`
	Chunked      bool                       `json:"chunked,omitempty"` // v2 RESULT; false retains v1 seq0 frames unchanged
	Live         bool                       `json:"live,omitempty"`    // v3 EXECUTING/RESULT/SUPERSEDED partial output
}
type journalData struct {
	Wire  []byte `json:"wire"`
	Sent  bool   `json:"sent,omitempty"`
	Acked bool   `json:"acked,omitempty"`
	Bytes int    `json:"bytes,omitempty"` // v3 live original length, retained after ACK crop
}

func OpenJournal(path, worker string) (*Journal, error) {
	if !filepath.IsAbs(path) || !workerIDPattern.MatchString(worker) {
		return nil, errors.New("WORKER_JOURNAL_CONFIG_INVALID")
	}
	path = filepath.Clean(path)
	parent := filepath.Dir(path)
	resolved, err := filepath.EvalSymlinks(parent)
	if err != nil || filepath.Clean(resolved) != parent {
		return nil, errors.New("WORKER_JOURNAL_PATH_INVALID")
	}
	for _, p := range []string{parent, path, path + ".lock"} {
		info, err := os.Lstat(p)
		if err != nil {
			if os.IsNotExist(err) && p != parent {
				continue
			}
			return nil, errors.New("WORKER_JOURNAL_PATH_INVALID")
		}
		if info.Mode()&os.ModeSymlink != 0 || (p == parent && !info.IsDir()) || (p != parent && !info.Mode().IsRegular()) {
			return nil, errors.New("WORKER_JOURNAL_PATH_INVALID")
		}
		if os.PathSeparator != '\\' && info.Mode().Perm()&0077 != 0 {
			return nil, errors.New("WORKER_JOURNAL_PERMISSIONS_INVALID")
		}
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("WORKER_JOURNAL_PATH_INVALID")
		}
	} else if !os.IsNotExist(err) {
		return nil, errors.New("WORKER_JOURNAL_READ_FAILED")
	}
	unlock, err := lockJournal(path + ".lock")
	if err != nil {
		return nil, errors.New("WORKER_JOURNAL_LOCKED")
	}
	j := &Journal{path: path, unlock: unlock, persist: persistJournal, image: journalImage{Version: journalVersion, Worker: worker, Records: map[string]journalRecord{}}}
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return j, nil
	}
	if err != nil {
		_ = unlock()
		return nil, errors.New("WORKER_JOURNAL_READ_FAILED")
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, journalLimit+1))
	closeErr := f.Close()
	if readErr != nil || closeErr != nil || len(raw) > journalLimit || !jsonUnique(raw) {
		_ = unlock()
		return nil, errors.New("WORKER_JOURNAL_CORRUPT")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var image journalImage
	if d.Decode(&image) != nil || d.Decode(new(any)) != io.EOF || validateImage(image, worker) != nil {
		_ = unlock()
		return nil, errors.New("WORKER_JOURNAL_CORRUPT")
	}
	j.image = image
	return j, nil
}
func (j *Journal) Close() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil
	}
	j.closed = true
	return j.unlock()
}
func (j *Journal) usable(ctx context.Context) error {
	if ctx == nil {
		return errors.New("WORKER_JOURNAL_CONTEXT_REQUIRED")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if j.closed {
		return errors.New("WORKER_JOURNAL_CLOSED")
	}
	if j.poisoned {
		return errors.New("WORKER_JOURNAL_REOPEN_REQUIRED")
	}
	return nil
}
func (j *Journal) ambiguous() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed || j.poisoned {
		return true
	}
	for _, r := range j.image.Records {
		if r.Phase == "EXECUTING" {
			return true
		}
	}
	return false
}
func (j *Journal) supersedeOlder(ctx context.Context, run string, generation uint64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(ctx); err != nil {
		return err
	}
	next := journalImage{Version: journalVersion, Worker: j.image.Worker, Records: map[string]journalRecord{}}
	changed := false
	for id, r := range j.image.Records {
		r = cloneRecord(r)
		m, err := decodeJournalFrame(r.Accepted)
		if err != nil {
			return errors.New("WORKER_JOURNAL_CORRUPT")
		}
		if m.Envelope.RunId == run && m.Envelope.GetFencingGeneration() < generation && (r.Phase == "ADMITTED" || r.Phase == "EXECUTING") {
			r.Phase = "SUPERSEDED"
			changed = true
		}
		next.Records[id] = r
	}
	if !changed {
		return nil
	}
	if err := validateImage(next, next.Worker); err != nil {
		return errors.New("WORKER_JOURNAL_TRANSITION_INVALID")
	}
	raw, err := json.Marshal(next)
	if err != nil || !j.fits(next, len(raw)) {
		return errors.New("WORKER_JOURNAL_QUOTA")
	}
	if err = j.persist(j.path, raw); err != nil {
		j.poisoned = true
		return errors.New("WORKER_JOURNAL_COMMIT_FAILED")
	}
	j.image = next
	return nil
}
func (j *Journal) superseded(run string, generation uint64) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, r := range j.image.Records {
		m, err := decodeJournalFrame(r.Accepted)
		if err != nil {
			return true
		}
		if m.Envelope.RunId == run && m.Envelope.GetFencingGeneration() > generation && r.Phase != "SUPERSEDED" {
			return true
		}
	}
	return false
}
func (j *Journal) record(ctx context.Context, id string) (journalRecord, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(ctx); err != nil {
		return journalRecord{}, false, err
	}
	r, ok := j.image.Records[id]
	return cloneRecord(r), ok, nil
}
func cloneRecord(r journalRecord) journalRecord {
	raw, _ := json.Marshal(r)
	var c journalRecord
	_ = json.Unmarshal(raw, &c)
	return c
}
func (j *Journal) change(ctx context.Context, id string, apply func(*journalRecord) error) error {
	return j.changeWithCompaction(ctx, id, "", apply)
}

const staleExecutingEvictAge = 48 * time.Hour

type journalEvictCandidate struct {
	id        string
	createdAt time.Time
	tier      int // 0 = committed RESULT, 1 = stale expired EXECUTING (>48h)
}

func evictableCommittedCandidates(records map[string]journalRecord, excludeDispatchID, excludeRunID string) []journalEvictCandidate {
	var candidates []journalEvictCandidate
	now := time.Now().UTC()
	for key, rec := range records {
		if key == excludeDispatchID {
			continue
		}
		m, err := decodeJournalFrame(rec.Accepted)
		if err != nil || m.Envelope == nil || m.Envelope.RunId == excludeRunID {
			continue
		}
		var ts time.Time
		if m.Envelope.CreatedAt != nil && m.Envelope.CreatedAt.IsValid() {
			ts = m.Envelope.CreatedAt.AsTime()
		}
		if rec.Phase == "RESULT" && rec.TerminalAck {
			allAcked := true
			for _, d := range rec.Data {
				if !d.Acked {
					allAcked = false
					break
				}
			}
			if allAcked {
				candidates = append(candidates, journalEvictCandidate{id: key, createdAt: ts, tier: 0})
			}
			continue
		}
		// A SUPERSEDED entry is dead after a higher-generation retry; an EXECUTING
		// or orphaned ADMITTED entry older than 48h (double the 24h max task timeout)
		// cannot lawfully hold an active PG lease anymore. Allow fallback eviction
		// behind committed RESULT records while keeping fresh (<48h) ADMITTED/EXECUTING protected.
		if (rec.Phase == "EXECUTING" || rec.Phase == "ADMITTED" || rec.Phase == "SUPERSEDED") &&
			!ts.IsZero() && now.Sub(ts) > staleExecutingEvictAge {
			candidates = append(candidates, journalEvictCandidate{id: key, createdAt: ts, tier: 1})
		}
	}
	sort.Slice(candidates, func(i, k int) bool {
		if candidates[i].tier != candidates[k].tier {
			return candidates[i].tier < candidates[k].tier
		}
		if !candidates[i].createdAt.Equal(candidates[k].createdAt) {
			return candidates[i].createdAt.Before(candidates[k].createdAt)
		}
		return candidates[i].id < candidates[k].id
	})
	return candidates
}

// PruneStaleExecuting removes orphaned EXECUTING journal entries older than
// maxAge (>= 26h, safely past the 24h maximum task timeout). Intended to be
// called on fresh agent startup before any task is running in this process.
func (j *Journal) PruneStaleExecuting(ctx context.Context, maxAge time.Duration) (int, error) {
	if maxAge < 26*time.Hour {
		maxAge = 26 * time.Hour
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(ctx); err != nil {
		return 0, err
	}
	now := time.Now().UTC()
	var staleIDs []string
	for key, rec := range j.image.Records {
		if rec.Phase != "EXECUTING" && rec.Phase != "ADMITTED" && rec.Phase != "SUPERSEDED" {
			continue
		}
		m, err := decodeJournalFrame(rec.Accepted)
		if err != nil || m.Envelope == nil || m.Envelope.CreatedAt == nil || !m.Envelope.CreatedAt.IsValid() {
			continue
		}
		if now.Sub(m.Envelope.CreatedAt.AsTime()) > maxAge {
			staleIDs = append(staleIDs, key)
		}
	}
	if len(staleIDs) == 0 {
		return 0, nil
	}
	next := journalImage{Version: journalVersion, Worker: j.image.Worker, Records: map[string]journalRecord{}}
	staleSet := make(map[string]bool, len(staleIDs))
	for _, id := range staleIDs {
		staleSet[id] = true
	}
	for key, r := range j.image.Records {
		if !staleSet[key] {
			next.Records[key] = cloneRecord(r)
		}
	}
	if err := validateImage(next, next.Worker); err != nil {
		return 0, errors.New("WORKER_JOURNAL_TRANSITION_INVALID")
	}
	raw, err := json.Marshal(next)
	if err != nil || !j.fits(next, len(raw)) {
		return 0, errors.New("WORKER_JOURNAL_QUOTA")
	}
	if err = j.persist(j.path, raw); err != nil {
		j.poisoned = true
		return 0, errors.New("WORKER_JOURNAL_COMMIT_FAILED")
	}
	j.image = next
	return len(staleIDs), nil
}

func (j *Journal) changeWithCompaction(ctx context.Context, id, compactForRunID string, apply func(*journalRecord) error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.usable(ctx); err != nil {
		return err
	}
	next := journalImage{Version: journalVersion, Worker: j.image.Worker, Records: map[string]journalRecord{}}
	for key, r := range j.image.Records {
		next.Records[key] = cloneRecord(r)
	}
	r := next.Records[id]
	if err := apply(&r); err != nil {
		return err
	}
	next.Records[id] = r
	var candidates []journalEvictCandidate
	if compactForRunID != "" && len(next.Records) > maxAttempts {
		candidates = evictableCommittedCandidates(next.Records, id, compactForRunID)
		for len(next.Records) > maxAttempts && len(candidates) > 0 {
			delete(next.Records, candidates[0].id)
			candidates = candidates[1:]
		}
	}
	if len(next.Records) > maxAttempts {
		return errors.New("WORKER_JOURNAL_QUOTA")
	}
	if err := validateImage(next, next.Worker); err != nil {
		return errors.New("WORKER_JOURNAL_TRANSITION_INVALID")
	}
	raw, err := json.Marshal(next)
	if err == nil && !j.fits(next, len(raw)) && compactForRunID != "" {
		if candidates == nil {
			candidates = evictableCommittedCandidates(next.Records, id, compactForRunID)
		}
		for !j.fits(next, len(raw)) && len(candidates) > 0 {
			delete(next.Records, candidates[0].id)
			candidates = candidates[1:]
			raw, err = json.Marshal(next)
			if err != nil {
				break
			}
		}
	}
	if err != nil || !j.fits(next, len(raw)) {
		return errors.New("WORKER_JOURNAL_QUOTA")
	}
	if err = j.persist(j.path, raw); err != nil {
		j.poisoned = true
		return errors.New("WORKER_JOURNAL_COMMIT_FAILED")
	}
	j.image = next
	return nil
}
func redactedWire(m *v2.WorkerTaskMessage) []byte {
	c := proto.Clone(m).(*v2.WorkerTaskMessage)
	c.Envelope.LeaseToken = ""
	raw, _ := proto.MarshalOptions{Deterministic: true}.Marshal(c)
	return raw
}
func decodeJournalFrame(raw []byte) (*v2.WorkerTaskMessage, error) {
	m := &v2.WorkerTaskMessage{}
	if proto.Unmarshal(raw, m) != nil || unknown(m) || m.Envelope == nil || m.Envelope.LeaseToken != "" {
		return nil, errors.New("WORKER_JOURNAL_CORRUPT")
	}
	return m, nil
}
func hydrated(raw []byte, token string) (*v2.WorkerTaskMessage, error) {
	m, err := decodeJournalFrame(raw)
	if err != nil {
		return nil, err
	}
	m.Envelope.LeaseToken = token
	return m, nil
}
func tokenHash(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}
func recordBinding(r journalRecord, e *v2.TaskEnvelope) bool {
	m, err := decodeJournalFrame(r.Accepted)
	if err != nil {
		return false
	}
	c := proto.Clone(e).(*v2.TaskEnvelope)
	c.LeaseToken = ""
	return sameAssignment(m.Envelope, c) && r.TokenHash == tokenHash(e.LeaseToken)
}

func (j *Journal) admit(ctx context.Context, o *v2.MasterTaskMessage, accepted *v2.WorkerTaskMessage) error {
	digest := offerDigest(o)
	return j.changeWithCompaction(ctx, o.Envelope.DispatchId, o.Envelope.RunId, func(r *journalRecord) error {
		if r.Phase != "" {
			return errors.New("WORKER_JOURNAL_ALREADY_ADMITTED")
		}
		if len(redactedWire(accepted)) > 4096 {
			return errors.New("WORKER_JOURNAL_ENVELOPE_LIMIT")
		}
		// Fencing is checked against the whole durable ledger before any
		// committed-record compaction; uncommitted or same-run entries are never evicted.
		for _, old := range j.image.Records {
			m, err := decodeJournalFrame(old.Accepted)
			if err != nil {
				return err
			}
			if m.Envelope.RunId == o.Envelope.RunId && m.Envelope.GetFencingGeneration() >= o.Envelope.GetFencingGeneration() {
				return errors.New("WORKER_AGENT_STALE_GENERATION")
			}
		}
		*r = journalRecord{Digest: hex.EncodeToString(digest[:]), TokenHash: tokenHash(o.Envelope.LeaseToken), Phase: "ADMITTED", Accepted: redactedWire(accepted)}
		return nil
	})
}
func (j *Journal) executing(ctx context.Context, id string) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "ADMITTED" {
			return errEffectUnknown
		}
		if len(r.Accepted) > 4096 {
			return errors.New("WORKER_JOURNAL_ENVELOPE_LIMIT")
		}
		r.Phase = "EXECUTING"
		return nil
	})
}
func (j *Journal) started(ctx context.Context, id string, m *v2.WorkerTaskMessage) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "EXECUTING" || len(r.Started) > 0 {
			return errors.New("WORKER_JOURNAL_START_INVALID")
		}
		r.Started = redactedWire(m)
		return nil
	})
}
func (j *Journal) result(ctx context.Context, id string, data []*v2.WorkerTaskMessage, terminal *v2.WorkerTaskMessage) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "EXECUTING" {
			return errors.New("WORKER_JOURNAL_RESULT_INVALID")
		}
		r.Phase = "RESULT"
		r.Chunked = true
		r.Terminal = redactedWire(terminal)
		for _, m := range data {
			r.Data = append(r.Data, journalData{Wire: redactedWire(m)})
		}
		return nil
	})
}

// recordSent runs only after the single writer reports successful Send. ACK
// processing cannot overtake this commit in the session event loop. A crash
// between Send and this commit causes safe re-send, never premature trimming.
func (j *Journal) recordSent(ctx context.Context, id, messageID string) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "RESULT" && !(r.Live && r.Phase == "EXECUTING") {
			return errors.New("WORKER_JOURNAL_RESULT_REQUIRED")
		}
		for i := range r.Data {
			m, err := decodeJournalFrame(r.Data[i].Wire)
			if err != nil {
				return err
			}
			if m.Envelope.MessageId == messageID {
				r.Data[i].Sent = true
				return nil
			}
		}
		if r.Phase != "RESULT" {
			return errors.New("WORKER_JOURNAL_SEND_BINDING_INVALID")
		}
		terminal, err := decodeJournalFrame(r.Terminal)
		if err != nil {
			return err
		}
		if terminal.Envelope.MessageId == messageID {
			r.TerminalSent = true
			return nil
		}
		return errors.New("WORKER_JOURNAL_SEND_BINDING_INVALID")
	})
}
func (j *Journal) ackData(ctx context.Context, id string, ack *v2.DurableAck) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		if r.Phase != "RESULT" && !(r.Live && r.Phase == "EXECUTING") {
			return errors.New("WORKER_JOURNAL_RESULT_REQUIRED")
		}
		indices, noop, err := ackPrefixWithWatermarks(r.Data, r.Compacted, ack)
		if err != nil {
			return err
		}
		if noop {
			return nil
		}
		for _, i := range indices {
			d := &r.Data[i]
			m, err := decodeJournalFrame(d.Wire)
			if err != nil {
				return err
			}
			b := m.GetDataBatch()
			d.Acked = true
			b.Records[0].Data = nil
			d.Wire = redactedWire(m)
		}
		return compactLiveAckedPrefix(r, ack.Stream)
	})
}

func compactLiveAckedPrefix(r *journalRecord, stream v2.StreamKind) error {
	if !r.Live {
		return nil
	}
	streamName, ok := streamKindName(stream)
	if !ok {
		return nil
	}
	var ackedIdx []int
	for i, d := range r.Data {
		m, err := decodeJournalFrame(d.Wire)
		if err != nil {
			return err
		}
		if m.GetDataBatch().Stream != stream {
			continue
		}
		if !d.Acked {
			break
		}
		ackedIdx = append(ackedIdx, i)
	}
	if len(ackedIdx) <= liveAckRetainWindow {
		return nil
	}
	dropCount := len(ackedIdx) - liveAckRetainWindow
	dropSet := make(map[int]bool, dropCount)
	wm := r.Compacted[streamName]
	for _, idx := range ackedIdx[:dropCount] {
		d := r.Data[idx]
		m, err := decodeJournalFrame(d.Wire)
		if err != nil {
			return err
		}
		rec := m.GetDataBatch().Records[0]
		wm.AckedCount++
		wm.AckedBytes += int64(d.Bytes)
		wm.BoundarySha = rec.Sha256
		dropSet[idx] = true
	}
	if r.Compacted == nil {
		r.Compacted = map[string]streamWatermark{}
	}
	r.Compacted[streamName] = wm
	kept := make([]journalData, 0, len(r.Data)-dropCount)
	for i, d := range r.Data {
		if !dropSet[i] {
			kept = append(kept, d)
		}
	}
	r.Data = kept
	return nil
}
func (j *Journal) ackTerminal(ctx context.Context, id string, ack *v2.TerminalCommitted) error {
	return j.change(ctx, id, func(r *journalRecord) error {
		m, err := decodeJournalFrame(r.Terminal)
		if err != nil {
			return err
		}
		if !r.TerminalSent || ack.ReportMessageId != m.Envelope.MessageId || ack.Status != m.GetTerminalReport().Status {
			return errors.New("WORKER_AGENT_TERMINAL_RECEIPT_MISMATCH")
		}
		r.TerminalAck = true
		return nil
	})
}
func persistJournal(path string, raw []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".worker-journal-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(raw)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return replaceJournal(name, path)
}

func validateImage(image journalImage, worker string) error {
	bad := func() error { return errors.New("WORKER_JOURNAL_CORRUPT") }
	if (image.Version < 1 || image.Version > journalVersion) || image.Worker != worker || image.Records == nil || len(image.Records) > maxAttempts {
		return bad()
	}
	for id, r := range image.Records {
		if r.Live && (image.Version < 3 || !r.Chunked || (r.Phase != "EXECUTING" && r.Phase != "RESULT" && r.Phase != "SUPERSEDED")) {
			return bad()
		}
		if r.Chunked && (image.Version == 1 || (r.Phase != "RESULT" && !r.Live)) {
			return bad()
		}
		if !uuidPattern.MatchString(id) || len(r.Digest) != 64 || len(r.TokenHash) != 64 {
			return bad()
		}
		if _, err := hex.DecodeString(r.Digest); err != nil {
			return bad()
		}
		if _, err := hex.DecodeString(r.TokenHash); err != nil {
			return bad()
		}
		accepted, err := decodeJournalFrame(r.Accepted)
		if err != nil || accepted.GetTaskAccepted() == nil || accepted.GetTaskAccepted().WorkerId != worker || accepted.Envelope.DispatchId != id {
			return bad()
		}
		e := proto.Clone(accepted.Envelope).(*v2.TaskEnvelope)
		e.LeaseToken = "journal-shape-only"
		if validateEnvelope(e, worker) != nil {
			return bad()
		}
		check := func(raw []byte) (*v2.WorkerTaskMessage, error) {
			m, err := decodeJournalFrame(raw)
			if err != nil || !sameAssignment(m.Envelope, accepted.Envelope) {
				return nil, bad()
			}
			c := proto.Clone(m.Envelope).(*v2.TaskEnvelope)
			c.LeaseToken = "journal-shape-only"
			if validateEnvelope(c, worker) != nil {
				return nil, bad()
			}
			return m, nil
		}
		if len(r.Started) > 0 {
			m, err := check(r.Started)
			if err != nil || m.GetTaskStarted() == nil {
				return bad()
			}
		}
		switch r.Phase {
		case "ADMITTED":
			if len(r.Started) > 0 {
				return bad()
			}
			fallthrough
		case "EXECUTING":
			if len(r.Terminal) > 0 || (!r.Live && len(r.Data) > 0) || r.TerminalSent || r.TerminalAck || (r.Live && len(r.Started) == 0) {
				return bad()
			}
		case "RESULT":
			m, err := check(r.Terminal)
			if err != nil || m.GetTerminalReport() == nil {
				return bad()
			}
			v := m.GetTerminalReport()
			if validateRunResult(RunResult{Status: v.Status, ExitCode: v.ExitCode, Failure: v.Failure}) != nil {
				return bad()
			}
			if v.Status == v2.TerminalStatus_SUCCEEDED && len(r.Started) == 0 {
				return bad()
			}
		case "SUPERSEDED":
			if len(r.Terminal) > 0 || (!r.Live && len(r.Data) > 0) || r.TerminalSent || r.TerminalAck || (r.Live && len(r.Started) == 0) {
				return bad()
			}
		default:
			return bad()
		}
		if r.TerminalAck && !r.TerminalSent {
			return bad()
		}
		ids := map[string]bool{accepted.Envelope.MessageId: true}
		for _, raw := range [][]byte{r.Started, r.Terminal} {
			if len(raw) == 0 {
				continue
			}
			m, err := decodeJournalFrame(raw)
			if err != nil || ids[m.Envelope.MessageId] {
				return bad()
			}
			ids[m.Envelope.MessageId] = true
		}
		if len(r.Compacted) > 0 && (image.Version < 3 || !r.Live || !r.Chunked || len(r.Started) == 0) {
			return bad()
		}
		limit := maxSpoolChunks
		if r.Live {
			limit = maxLiveRecords
		}
		if (!r.Chunked && len(r.Data) > 2) || len(r.Data) > limit {
			return bad()
		}
		nextSeq := map[v2.StreamKind]uint64{}
		uncompactedCount := map[v2.StreamKind]int{}
		unacked := map[v2.StreamKind]bool{}
		streamBytes := map[v2.StreamKind]int64{}
		for name, wm := range r.Compacted {
			kind, ok := parseStreamKindName(name)
			if !ok || wm.AckedCount == 0 || wm.AckedCount > maxLiveStreamRecords ||
				wm.AckedBytes <= 0 || wm.AckedBytes > maxLiveStreamBytes ||
				wm.AckedBytes > int64(wm.AckedCount)*int64(maxSpoolChunkBytes) ||
				len(wm.BoundarySha) != 64 || wm.BoundarySha != strings.ToLower(wm.BoundarySha) {
				return bad()
			}
			if _, err := hex.DecodeString(wm.BoundarySha); err != nil {
				return bad()
			}
			nextSeq[kind] = wm.AckedCount
			streamBytes[kind] = wm.AckedBytes
		}
		for _, d := range r.Data {
			m, err := check(d.Wire)
			if err != nil {
				return bad()
			}
			if ids[m.Envelope.MessageId] {
				return bad()
			}
			ids[m.Envelope.MessageId] = true
			b := m.GetDataBatch()
			if b == nil || (b.Stream != v2.StreamKind_STDOUT && b.Stream != v2.StreamKind_STDERR && b.Stream != v2.StreamKind_EVENT) || len(b.Records) != 1 {
				return bad()
			}
			v := b.Records[0]
			if v == nil || v.Seq == nil || *v.Seq != nextSeq[b.Stream] || (!r.Chunked && *v.Seq != 0) || len(v.Sha256) != 64 || len(v.Data) > maxSpoolStreamBytes {
				return bad()
			}
			if b.Stream == v2.StreamKind_EVENT {
				if v.EventId == nil || !uuidPattern.MatchString(v.GetEventId()) || (!d.Acked && validateEventRecord(v.Data, accepted.Envelope, *v.Seq, v.GetEventId()) != nil) {
					return bad()
				}
			} else if v.EventId != nil {
				return bad()
			}
			nextSeq[b.Stream]++
			uncompactedCount[b.Stream]++
			if r.Live {
				if len(v.Data) > maxSpoolChunkBytes || uncompactedCount[b.Stream] > maxLiveRecords/2 || nextSeq[b.Stream] > maxLiveStreamRecords {
					return bad()
				}
			} else if r.Chunked {
				streamLimit := maxSpoolStreamBytes / maxSpoolChunkBytes
				if len(v.Data) > maxSpoolChunkBytes || nextSeq[b.Stream] > uint64(streamLimit) {
					return bad()
				}
			}
			if r.Live {
				if d.Bytes <= 0 || d.Bytes > maxSpoolChunkBytes || (!d.Acked && d.Bytes != len(v.Data)) {
					return bad()
				}
				streamBytes[b.Stream] += int64(d.Bytes)
			} else {
				if d.Bytes != 0 {
					return bad()
				}
				streamBytes[b.Stream] += int64(len(v.Data))
			}
			streamByteLimit := int64(maxSpoolStreamBytes)
			if r.Live {
				streamByteLimit = maxLiveStreamBytes
			}
			if streamBytes[b.Stream] > streamByteLimit {
				return bad()
			}
			if _, err := hex.DecodeString(v.Sha256); err != nil || v.Sha256 != strings.ToLower(v.Sha256) {
				return bad()
			}
			h := sha256.Sum256(v.Data)
			if d.Acked {
				if !d.Sent || len(v.Data) != 0 || unacked[b.Stream] {
					return bad()
				}
			} else {
				unacked[b.Stream] = true
				if (r.Chunked && len(v.Data) == 0) || hex.EncodeToString(h[:]) != v.Sha256 {
					return bad()
				}
			}
		}
	}
	return nil
}

func (a *Agent) restore(ctx context.Context, o *v2.MasterTaskMessage) (*attempt, bool, error) {
	if a.journal.superseded(o.Envelope.RunId, o.Envelope.GetFencingGeneration()) {
		return nil, true, errors.New("WORKER_AGENT_STALE_GENERATION")
	}
	r, ok, err := a.journal.record(ctx, o.Envelope.DispatchId)
	if err != nil || !ok {
		return nil, ok, err
	}
	h := offerDigest(o)
	if !recordBinding(r, o.Envelope) || r.Digest != hex.EncodeToString(h[:]) {
		return nil, true, errors.New("WORKER_AGENT_OFFER_CONFLICT")
	}
	if r.Phase == "EXECUTING" {
		return nil, true, errEffectUnknown
	}
	accepted, err := hydrated(r.Accepted, o.Envelope.LeaseToken)
	if err != nil {
		return nil, true, err
	}
	item := &attempt{offer: proto.Clone(o).(*v2.MasterTaskMessage), digest: h, accepted: accepted, phase: "ACCEPTING", deadline: time.Now().Add(a.cfg.AcceptedTimeout)}
	if r.Phase == "RESULT" {
		item.phase = "TERMINAL"
		if r.TerminalAck {
			item.phase = "COMMITTED"
		}
		if len(r.Started) > 0 {
			item.started, err = hydrated(r.Started, o.Envelope.LeaseToken)
			if err != nil {
				return nil, true, err
			}
			item.startedLocally.Store(true)
		}
		item.terminal, err = hydrated(r.Terminal, o.Envelope.LeaseToken)
		if err != nil {
			return nil, true, err
		}
		// Replay reads unacknowledged frames from the Journal, not a second
		// unbounded in-memory copy retained after durable cropping.
	}
	if r.Phase == "SUPERSEDED" {
		return nil, true, errors.New("WORKER_AGENT_STALE_GENERATION")
	}
	return item, true, nil
}
func (a *Agent) replay(ctx context.Context, w *sender, item *attempt) error {
	if a.journal == nil {
		if err := w.task(item.accepted); err != nil {
			return err
		}
		if item.phase == "TERMINAL" || item.phase == "COMMITTED" {
			for _, m := range item.data {
				if err := w.task(m); err != nil {
					return err
				}
			}
			return w.task(item.terminal)
		}
		return nil
	}
	if item.phase == "ACCEPTING" {
		item.deadline = time.Now().Add(a.cfg.AcceptedTimeout)
		return w.task(item.accepted)
	}
	if item.phase == "RUNNING" {
		return w.task(item.accepted)
	}
	r, _, err := a.journal.record(ctx, item.offer.Envelope.DispatchId)
	if err != nil {
		return err
	}
	// RESULT is possible only after AcceptedCommitted. Replaying Accepted is
	// unnecessary and PG correctly rejects it after terminal/lease expiry.
	// Replay Started (same immutable ID) if terminal is still unconfirmed:
	// it may have been sent but not committed before the connection failed.
	if !r.TerminalAck {
		if len(r.Started) > 0 && item.phase != "RESULT" {
			m, err := hydrated(r.Started, item.offer.Envelope.LeaseToken)
			if err != nil {
				return err
			}
			if err = w.task(m); err != nil {
				return err
			}
		}
	}
	for _, d := range r.Data {
		if d.Acked {
			continue
		}
		m, err := hydrated(d.Wire, item.offer.Envelope.LeaseToken)
		if err != nil {
			return err
		}
		if err = w.task(m); err != nil {
			return err
		}
		if err = a.journal.recordSent(ctx, item.offer.Envelope.DispatchId, m.Envelope.MessageId); err != nil {
			return err
		}
	}
	if !r.TerminalAck {
		if err = w.task(item.terminal); err != nil {
			return err
		}
		return a.journal.recordSent(ctx, item.offer.Envelope.DispatchId, item.terminal.Envelope.MessageId)
	}
	return nil
}

func (a *Agent) persistExecutionTerminal(ctx context.Context, item *attempt, result RunResult) (*v2.WorkerTaskMessage, error) {
	if err := validateRunResult(result); err != nil {
		return nil, err
	}
	if result.Status == v2.TerminalStatus_SUCCEEDED && !item.startedLocally.Load() {
		return nil, errors.New("WORKER_AGENT_START_REQUIRED")
	}
	data, err := outputMessages(item.offer.Envelope, result)
	if err != nil {
		return nil, err
	}
	terminal, err := workerMessage(item.offer.Envelope, &v2.WorkerTaskMessage_TerminalReport{TerminalReport: &v2.TerminalReport{Status: result.Status, ExitCode: result.ExitCode, Failure: result.Failure}})
	if err != nil {
		return nil, err
	}
	if err = a.journal.result(ctx, item.offer.Envelope.DispatchId, data, terminal); err != nil {
		return nil, err
	}
	return terminal, nil
}

func (a *Agent) persistExecution(ctx context.Context, item *attempt, result RunResult) error {
	terminal, err := a.persistExecutionTerminal(ctx, item, result)
	if err != nil {
		return err
	}
	item.data = nil // durable replay source is exclusively the journal image
	item.terminal = terminal
	return nil
}
