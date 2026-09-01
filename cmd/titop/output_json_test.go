package main

import (
	bytebuf "bytes"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"titop/internal/monitor"
)

func TestWriteJSONSnapshotContract(t *testing.T) {
	snapshot := monitor.Snapshot{
		At: time.Unix(10, 0), QPS: 0,
		Availability: map[string]bool{"cluster/qps": true, "cluster/tps": false},
		Stale:        map[string]time.Time{},
	}
	sqlSnapshot := sqlSnapshot{tlsStatus: "N/A", sessionErr: errors.New("permission denied")}
	var out bytebuf.Buffer
	if err := writeJSONSnapshot(&out, "http://prometheus:9090", snapshot, sqlSnapshot); err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(out.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload["schema_version"] != float64(jsonSchemaVersion) {
		t.Fatalf("schema_version = %#v", payload["schema_version"])
	}
	gotSnapshot := payload["snapshot"].(map[string]any)
	availability := gotSnapshot["Availability"].(map[string]any)
	if availability["cluster/qps"] != true || availability["cluster/tps"] != false {
		t.Fatalf("availability = %#v", availability)
	}
	sqlOutput := payload["sql"].(map[string]any)
	if sqlOutput["errors"].(map[string]any)["sessions"] != "permission denied" {
		t.Fatalf("sql errors = %#v", sqlOutput["errors"])
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }

func TestWriteJSONSnapshotReturnsEncoderError(t *testing.T) {
	if err := writeJSONSnapshot(failingWriter{}, "http://prometheus:9090", monitor.Snapshot{}, sqlSnapshot{}); err == nil {
		t.Fatal("expected encoder error")
	}
}
