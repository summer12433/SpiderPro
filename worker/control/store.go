package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const maxLedgerBytes = 4 << 20
const maxLedgerRecords = 4096

type fileImage struct {
	Version int                     `json:"version"`
	Records map[string]LedgerRecord `json:"records"`
}

// FileStore holds an exclusive OS lock until Close. Failed persistence poisons
// the handle: outcome may be ambiguous, so no success is issued until reopen.
// Windows uses write-through replacement; Linux fsyncs the parent directory.
// Neither mechanism by itself is evidence of power-loss recovery testing.
type FileStore struct {
	mu               sync.Mutex
	path             string
	records          map[string]LedgerRecord
	unlock           func() error
	closed, poisoned bool
	persist          func(string, []byte) error
}

// FinalReceipts snapshots stable local outcomes for one authenticated Worker.
// No token, payload or execution permission is returned. The Agent may resend
// these over the independent confirmation RPC after reconnect; effects never
// run again. The existing 4096-record ledger quota bounds this sweep.
func (s *FileStore) FinalReceipts(ctx context.Context, worker string) ([]Ack, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(ctx); err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(s.records))
	for id, r := range s.records {
		if r.State == stateFinal && !r.Confirmed && r.Ack.WorkerID == worker {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	acks := make([]Ack, 0, len(ids))
	for _, id := range ids {
		acks = append(acks, s.records[id].Ack)
	}
	return acks, nil
}

// MarkConfirmed persists that Master has durably committed a FINAL receipt so
// reconnect sweeps do not repeatedly replay already-confirmed entries.
func (s *FileStore) MarkConfirmed(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(ctx); err != nil {
		return err
	}
	rec, ok := s.records[id]
	if !ok || rec.State != stateFinal || rec.Confirmed {
		return nil
	}
	rec.Confirmed = true
	return s.commit(id, rec)
}

func OpenFileStore(path string) (*FileStore, error) {
	if path == "" || !filepath.IsAbs(path) {
		return nil, errors.New("WORKER_CONTROL_STORE_PATH_INVALID")
	}
	path = filepath.Clean(path)
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("WORKER_CONTROL_STORE_PATH_INVALID")
		}
	} else if !os.IsNotExist(err) {
		return nil, errors.New("WORKER_CONTROL_STORE_READ_FAILED")
	}
	// Caller provisions an existing private directory; no symlink aliases.
	parent := filepath.Dir(path)
	resolved, err := filepath.EvalSymlinks(parent)
	if err != nil || filepath.Clean(resolved) != parent {
		return nil, errors.New("WORKER_CONTROL_STORE_PATH_INVALID")
	}
	unlock, err := lockLedger(path + ".lock")
	if err != nil {
		return nil, errors.New("WORKER_CONTROL_STORE_LOCKED")
	}
	s := &FileStore{path: path, records: map[string]LedgerRecord{}, unlock: unlock, persist: persistImage}
	image, err := readImage(path)
	if err != nil {
		_ = unlock()
		return nil, err
	}
	if image != nil {
		s.records = image.Records
	}
	return s, nil
}
func readImage(path string) (*fileImage, error) {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, errors.New("WORKER_CONTROL_STORE_READ_FAILED")
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxLedgerBytes+1))
	if err != nil || len(raw) > maxLedgerBytes {
		return nil, errors.New("WORKER_CONTROL_STORE_CORRUPT")
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var image fileImage
	if decoder.Decode(&image) != nil || image.Version != 1 || image.Records == nil || len(image.Records) > maxLedgerRecords {
		return nil, errors.New("WORKER_CONTROL_STORE_CORRUPT")
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, errors.New("WORKER_CONTROL_STORE_CORRUPT")
	}
	for id, record := range image.Records {
		if !validRecord(id, record) {
			return nil, errors.New("WORKER_CONTROL_STORE_CORRUPT")
		}
	}
	return &image, nil
}
func (s *FileStore) Get(ctx context.Context, id string) (LedgerRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(ctx); err != nil {
		return LedgerRecord{}, false, err
	}
	record, ok := s.records[id]
	return record, ok, nil
}
func (s *FileStore) PutPending(ctx context.Context, id string, record LedgerRecord) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(ctx); err != nil {
		return false, err
	}
	if !validRecord(id, record) || record.State != statePending {
		return false, errors.New("WORKER_CONTROL_STORE_RECORD_INVALID")
	}
	if _, ok := s.records[id]; ok {
		return false, nil
	}
	if err := s.commit(id, record); err != nil {
		return false, err
	}
	return true, nil
}
func (s *FileStore) PutFinal(ctx context.Context, id string, record LedgerRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.usable(ctx); err != nil {
		return err
	}
	if err := finalTransition(s.records, id, record); err != nil {
		return err
	}
	return s.commit(id, record)
}
func (s *FileStore) usable(ctx context.Context) error {
	if ctx == nil {
		return errors.New("WORKER_CONTROL_CONTEXT_REQUIRED")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed {
		return errors.New("WORKER_CONTROL_STORE_CLOSED")
	}
	if s.poisoned {
		return errors.New("WORKER_CONTROL_STORE_REOPEN_REQUIRED")
	}
	return nil
}

type controlEvictCandidate struct {
	id        string
	updatedAt time.Time
	sameDisp  bool
	confirmed bool
}

func evictableFinalControls(records map[string]LedgerRecord, excludeID, excludeDispatchID string) []controlEvictCandidate {
	var out []controlEvictCandidate
	for k, r := range records {
		if k == excludeID || r.State != stateFinal {
			continue
		}
		out = append(out, controlEvictCandidate{
			id:        k,
			updatedAt: r.UpdatedAt,
			sameDisp:  excludeDispatchID != "" && r.Ack.DispatchID == excludeDispatchID,
			confirmed: r.Confirmed,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].sameDisp != out[j].sameDisp {
			return !out[i].sameDisp
		}
		if out[i].confirmed != out[j].confirmed {
			return out[i].confirmed
		}
		if !out[i].updatedAt.Equal(out[j].updatedAt) {
			return out[i].updatedAt.Before(out[j].updatedAt)
		}
		return out[i].id < out[j].id
	})
	return out
}

func (s *FileStore) commit(id string, record LedgerRecord) error {
	// Copy-on-write: speculative state is never installed before disk commit.
	next := make(map[string]LedgerRecord, len(s.records)+1)
	for k, v := range s.records {
		next[k] = v
	}
	next[id] = record
	var candidates []controlEvictCandidate
	if len(next) > maxLedgerRecords {
		candidates = evictableFinalControls(next, id, record.Ack.DispatchID)
		for len(next) > maxLedgerRecords && len(candidates) > 0 {
			delete(next, candidates[0].id)
			candidates = candidates[1:]
		}
		if len(next) > maxLedgerRecords {
			return errors.New("WORKER_CONTROL_STORE_QUOTA")
		}
	}
	data, err := json.Marshal(fileImage{Version: 1, Records: next})
	if err == nil && len(data) > maxLedgerBytes {
		if candidates == nil {
			candidates = evictableFinalControls(next, id, record.Ack.DispatchID)
		}
		for len(data) > maxLedgerBytes && len(candidates) > 0 {
			delete(next, candidates[0].id)
			candidates = candidates[1:]
			data, err = json.Marshal(fileImage{Version: 1, Records: next})
			if err != nil {
				break
			}
		}
	}
	if err != nil || len(data) > maxLedgerBytes {
		return errors.New("WORKER_CONTROL_STORE_QUOTA")
	}
	if err := s.persist(s.path, data); err != nil {
		s.poisoned = true
		return errors.New("WORKER_CONTROL_STORE_COMMIT_FAILED")
	}
	s.records = next
	return nil
}
func (s *FileStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if err := s.unlock(); err != nil {
		return errors.New("WORKER_CONTROL_STORE_CLOSE_FAILED")
	}
	return nil
}
func persistImage(path string, data []byte) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".control-intents-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	_, writeErr := f.Write(data)
	if writeErr == nil {
		writeErr = f.Sync()
	}
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	return replaceLedger(name, path)
}
func validRecord(id string, record LedgerRecord) bool {
	a := record.Ack
	if !uuidPattern.MatchString(id) || a.MessageID != id || !uuidPattern.MatchString(a.RunID) || !uuidPattern.MatchString(a.AttemptID) || !uuidPattern.MatchString(a.DispatchID) || !workerPattern.MatchString(a.WorkerID) || a.FencingGeneration == 0 || a.FencingGeneration > math.MaxInt64 || !digestPattern.MatchString(a.MessageDigest) || a.Duplicate || record.UpdatedAt.IsZero() || (a.Kind != KindCancel && a.Kind != KindLeaseRenew) {
		return false
	}
	if record.State == statePending {
		return !record.Confirmed && a.Status == StatusPending && a.Code == "" && a.LeaseExpiresAt.IsZero()
	}
	if record.State != stateFinal {
		return false
	}
	if a.Status == StatusRejected {
		return validResultCode(a.Code) && a.LeaseExpiresAt.IsZero()
	}
	if a.Status != StatusApplied || a.Code != "" {
		return false
	}
	return (a.Kind == KindCancel && a.LeaseExpiresAt.IsZero()) || (a.Kind == KindLeaseRenew && !a.LeaseExpiresAt.IsZero())
}
func validResultCode(code string) bool {
	return code == "WORKER_CONTROL_EXECUTOR_REQUIRED" || code == "WORKER_CONTROL_EXECUTION_FAILED" || code == "WORKER_CONTROL_LEASE_EXPIRED" || code == "WORKER_CONTROL_LEASE_RESULT_INVALID"
}
func finalTransition(records map[string]LedgerRecord, id string, record LedgerRecord) error {
	if !validRecord(id, record) || record.State != stateFinal {
		return errors.New("WORKER_CONTROL_STORE_RECORD_INVALID")
	}
	old, ok := records[id]
	if !ok || old.Ack.MessageDigest != record.Ack.MessageDigest || old.Ack.Kind != record.Ack.Kind || old.Ack.RunID != record.Ack.RunID || old.Ack.AttemptID != record.Ack.AttemptID || old.Ack.DispatchID != record.Ack.DispatchID || old.Ack.WorkerID != record.Ack.WorkerID || old.Ack.FencingGeneration != record.Ack.FencingGeneration {
		return errors.New("WORKER_CONTROL_MESSAGE_CONFLICT")
	}
	oldAck, newAck := old.Ack, record.Ack
	// JSON drops monotonic clock metadata and may change the Location pointer.
	// Compare the instant semantically rather than comparing time internals.
	sameExpiry := oldAck.LeaseExpiresAt.Equal(newAck.LeaseExpiresAt)
	oldAck.LeaseExpiresAt, newAck.LeaseExpiresAt = time.Time{}, time.Time{}
	if old.State == stateFinal && (oldAck != newAck || !sameExpiry) {
		return errors.New("WORKER_CONTROL_MESSAGE_CONFLICT")
	}
	return nil
}

// MemoryStore is a non-durable test double, never a production default.
type MemoryStore struct {
	mu      sync.Mutex
	records map[string]LedgerRecord
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{records: map[string]LedgerRecord{}} }
func (s *MemoryStore) Get(ctx context.Context, id string) (LedgerRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return LedgerRecord{}, false, err
	}
	r, ok := s.records[id]
	return r, ok, nil
}
func (s *MemoryStore) PutPending(ctx context.Context, id string, r LedgerRecord) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if !validRecord(id, r) || r.State != statePending {
		return false, errors.New("WORKER_CONTROL_STORE_RECORD_INVALID")
	}
	if _, ok := s.records[id]; ok {
		return false, nil
	}
	s.records[id] = r
	return true, nil
}
func (s *MemoryStore) PutFinal(ctx context.Context, id string, r LedgerRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := finalTransition(s.records, id, r); err != nil {
		return err
	}
	s.records[id] = r
	return nil
}
func (s *MemoryStore) MarkConfirmed(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	rec, ok := s.records[id]
	if !ok || rec.State != stateFinal || rec.Confirmed {
		return nil
	}
	rec.Confirmed = true
	s.records[id] = rec
	return nil
}
