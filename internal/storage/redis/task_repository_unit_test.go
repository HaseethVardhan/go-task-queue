package redis

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestOpen_RejectsEmptyAddr(t *testing.T) {
	if _, err := Open(context.Background(), Config{Addr: "   "}); err == nil {
		t.Fatal("Open() expected error for empty addr, got nil")
	}
}

func TestComputeIdempotencyHash_CanonicalJSON(t *testing.T) {
	h1 := computeIdempotencyHash("email.send", json.RawMessage(`{"a":1,"b":{"x":true,"y":[1,2,3]}}`))
	h2 := computeIdempotencyHash("email.send", json.RawMessage(`{ "b" : { "y": [1, 2, 3], "x": true }, "a" : 1 }`))
	if h1 != h2 {
		t.Errorf("equivalent JSON produced different hashes: %s vs %s", h1, h2)
	}

	hDiffVal := computeIdempotencyHash("email.send", json.RawMessage(`{"a":2,"b":{"x":true,"y":[1,2,3]}}`))
	if h1 == hDiffVal {
		t.Error("different JSON values produced identical hash")
	}

	hDiffType := computeIdempotencyHash("report.generate", json.RawMessage(`{"a":1,"b":{"x":true,"y":[1,2,3]}}`))
	if h1 == hDiffType {
		t.Error("different task types produced identical hash")
	}

	hEmpty1 := computeIdempotencyHash("demo", nil)
	hEmpty2 := computeIdempotencyHash("demo", json.RawMessage(`  {}  `))
	if hEmpty1 != hEmpty2 {
		t.Errorf("empty payload hash %s != {} hash %s", hEmpty1, hEmpty2)
	}
}

func TestParseTaskFromMap_AllFields(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	fields := map[string]string{
		"id":                  "task-123",
		"type":                "email.send",
		"payload":             `{"to":"a@b.com"}`,
		"idempotency_key":     "idem-123",
		"status":              "processing",
		"attempts":            "2",
		"fencing_token":       "3",
		"available_at_us":     "1734700000000000",
		"last_error":          "temporary failure",
		"last_attempt_at_us":  "1734700001000000",
		"worker_id":           "worker-7",
		"lease_expires_at_us": "1734700031000000",
		"created_at_us":       "1734699990000000",
		"completed_at_us":     "1734700040000000",
	}

	got, err := parseTaskFromMap(fields)
	if err != nil {
		t.Fatalf("parseTaskFromMap() error = %v", err)
	}
	if got.ID != "task-123" || got.Type != "email.send" || got.IdempotencyKey != "idem-123" {
		t.Errorf("unexpected identity fields: %+v", got)
	}
	if got.Attempts != 2 || got.FencingToken != 3 || got.Status != "processing" {
		t.Errorf("unexpected state fields: %+v", got)
	}
	if got.LastError == nil || *got.LastError != "temporary failure" {
		t.Errorf("LastError = %v, want temporary failure", got.LastError)
	}
	if got.WorkerID == nil || *got.WorkerID != "worker-7" {
		t.Errorf("WorkerID = %v, want worker-7", got.WorkerID)
	}
	if got.LastAttemptAt == nil || got.LeaseExpiresAt == nil || got.CreatedAt == nil || got.CompletedAt == nil {
		t.Errorf("expected all timestamp pointers to be populated: %+v", got)
	}
	_ = now
}

func TestParseClaimedTaskPositional_AllFields(t *testing.T) {
	vals := []any{
		"task-456",
		"hash.sha256",
		`{"iterations":10}`,
		"idem-456",
		"processing",
		"2",
		"1734700000000000",
		"transient err",
		"1734700001000000",
		"worker-2",
		"1734700031000000",
		"4",
		"1734699990000000",
	}

	got, err := parseClaimedTaskPositional(vals)
	if err != nil {
		t.Fatalf("parseClaimedTaskPositional() error = %v", err)
	}
	if got.ID != "task-456" || got.Type != "hash.sha256" || got.IdempotencyKey != "idem-456" {
		t.Errorf("unexpected identity fields: %+v", got)
	}
	if got.Status != "processing" || got.Attempts != 2 || got.FencingToken != 4 {
		t.Errorf("unexpected state fields: %+v", got)
	}
	if got.LastError == nil || *got.LastError != "transient err" {
		t.Errorf("LastError = %v, want transient err", got.LastError)
	}
	if got.WorkerID == nil || *got.WorkerID != "worker-2" {
		t.Errorf("WorkerID = %v, want worker-2", got.WorkerID)
	}
	if got.LastAttemptAt == nil || got.LeaseExpiresAt == nil || got.CreatedAt == nil {
		t.Errorf("expected timestamp pointers to be populated: %+v", got)
	}
}
