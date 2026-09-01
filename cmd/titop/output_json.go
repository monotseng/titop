package main

import (
	"encoding/json"
	"io"

	"titop/internal/monitor"
	"titop/internal/tidbsql"
)

const jsonSchemaVersion = 2

type jsonSQLOutput struct {
	Sessions         []tidbsql.Session          `json:"sessions,omitempty"`
	LongQueries      int                        `json:"long_queries"`
	LongTransactions int                        `json:"long_transactions"`
	TLSConfig        string                     `json:"tls_config"`
	SchemaLoad       tidbsql.SchemaLoadSnapshot `json:"schema_load"`
	Errors           map[string]string          `json:"errors,omitempty"`
}

type jsonSnapshot struct {
	SchemaVersion int              `json:"schema_version"`
	Prometheus    string           `json:"prometheus"`
	Snapshot      monitor.Snapshot `json:"snapshot"`
	SQL           jsonSQLOutput    `json:"sql"`
}

func writeJSONSnapshot(w io.Writer, endpoint string, snapshot monitor.Snapshot, sqlSnap sqlSnapshot) error {
	errors := make(map[string]string)
	for name, err := range map[string]error{"sessions": sqlSnap.sessionErr, "transactions": sqlSnap.transactionErr, "tls": sqlSnap.tlsErr, "schema": sqlSnap.schemaErr} {
		if err != nil {
			errors[name] = err.Error()
		}
	}
	payload := jsonSnapshot{
		SchemaVersion: jsonSchemaVersion,
		Prometheus:    endpoint,
		Snapshot:      snapshot,
		SQL: jsonSQLOutput{
			Sessions: sqlSnap.sessions, LongQueries: sqlSnap.longQueries,
			LongTransactions: sqlSnap.longTransactions, TLSConfig: sqlSnap.tlsStatus,
			SchemaLoad: sqlSnap.schemaLoad, Errors: errors,
		},
	}
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(payload)
}
