package agent

import (
	"encoding/json"
	"errors"

	v2 "crawler-platform/contracts/gen/agent/v2"
)

// validateEventRecord keeps the Worker-side event identity contract aligned
// with Gateway PostgreSQL. Event bytes are JSON and carry the assignment and
// event identity again so a replay cannot move an event between attempts.
// Extra event fields are intentionally preserved; only the binding fields are
// owned by the platform.
func validateEventRecord(data []byte, envelope *v2.TaskEnvelope, seq uint64, eventID string) error {
	if envelope == nil || !uuidPattern.MatchString(eventID) || len(data) == 0 {
		return errors.New("WORKER_EVENT_RECORD_INVALID")
	}
	var value struct {
		RunID     string  `json:"run_id"`
		AttemptID string  `json:"attempt_id"`
		EventID   string  `json:"event_id"`
		Seq       *uint64 `json:"seq"`
	}
	if err := json.Unmarshal(data, &value); err != nil || value.RunID != envelope.RunId || value.AttemptID != envelope.AttemptId || value.EventID != eventID || value.Seq == nil || *value.Seq != seq {
		return errors.New("WORKER_EVENT_RECORD_INVALID")
	}
	return nil
}

func eventRecordID(data []byte, envelope *v2.TaskEnvelope, seq uint64) (string, error) {
	var value struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(data, &value); err != nil || !uuidPattern.MatchString(value.EventID) {
		return "", errors.New("WORKER_EVENT_RECORD_INVALID")
	}
	if err := validateEventRecord(data, envelope, seq, value.EventID); err != nil {
		return "", err
	}
	return value.EventID, nil
}
