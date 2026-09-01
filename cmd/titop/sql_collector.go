package main

import (
	"context"
	"time"

	"titop/internal/monitor"
	"titop/internal/tidbsql"
)

type sqlSnapshot struct {
	sessions                      []tidbsql.Session
	longQueries, longTransactions int
	sessionErr, transactionErr    error
	tlsStatus                     string
	tlsErr                        error
	schemaLoad                    tidbsql.SchemaLoadSnapshot
	schemaErr                     error
}

func (s sqlSnapshot) hasErrors() bool {
	return s.sessionErr != nil || s.transactionErr != nil || s.tlsErr != nil || s.schemaErr != nil
}

func (s sqlSnapshot) errorCount() int {
	count := 0
	for _, err := range []error{s.sessionErr, s.transactionErr, s.tlsErr, s.schemaErr} {
		if err != nil {
			count++
		}
	}
	return count
}

type sqlCollector struct {
	client    *tidbsql.Client
	tracker   *tidbsql.SchemaTracker
	tlsStatus string
	tlsErr    error
	tlsAt     time.Time
	schemaErr error
}

func newSQLCollector(client *tidbsql.Client, tracker *tidbsql.SchemaTracker) *sqlCollector {
	return &sqlCollector{client: client, tracker: tracker, tlsStatus: "N/A"}
}

func (c *sqlCollector) collect(ctx context.Context, instances []monitor.Instance, timeout, longQueryThreshold, longTxnThreshold time.Duration, includeSchema bool) sqlSnapshot {
	result := sqlSnapshot{tlsStatus: "N/A"}
	if c.client == nil {
		return result
	}
	connectCtx, cancel := context.WithTimeout(ctx, timeout)
	err := c.client.Connect(connectCtx, instances)
	cancel()
	if err != nil {
		result.sessionErr, result.transactionErr, result.tlsErr = err, err, err
		if includeSchema {
			result.schemaErr = err
		}
		return result
	}
	queryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	type response struct {
		kind     string
		sessions []tidbsql.Session
		count    int
		status   string
		samples  []tidbsql.SchemaSample
		err      error
	}
	queryTLS := c.tlsAt.IsZero() || time.Since(c.tlsAt) >= 5*time.Minute
	total := 2
	if queryTLS {
		total++
	}
	if includeSchema {
		total++
	}
	responses := make(chan response, total)
	go func() {
		rows, err := c.client.ActiveSessions(queryCtx)
		responses <- response{kind: "sessions", sessions: rows, err: err}
	}()
	go func() {
		count, err := c.client.LongTransactionCount(queryCtx, longTxnThreshold)
		responses <- response{kind: "transactions", count: count, err: err}
	}()
	if queryTLS {
		go func() {
			status, err := c.client.ClusterTLSStatus(queryCtx)
			responses <- response{kind: "tls", status: status, err: err}
		}()
	} else {
		result.tlsStatus, result.tlsErr = c.tlsStatus, c.tlsErr
	}
	if includeSchema {
		go func() {
			samples, err := c.client.SchemaSummary(queryCtx, c.tracker.LastSample())
			responses <- response{kind: "schema", samples: samples, err: err}
		}()
	} else {
		result.schemaErr = c.schemaErr
	}
	for range total {
		response := <-responses
		switch response.kind {
		case "sessions":
			result.sessions, result.sessionErr = response.sessions, response.err
			if response.err == nil {
				result.longQueries = longQueryCount(response.sessions, longQueryThreshold)
			}
		case "transactions":
			result.longTransactions, result.transactionErr = response.count, response.err
		case "tls":
			result.tlsStatus, result.tlsErr = response.status, response.err
			if response.err == nil {
				c.tlsStatus, c.tlsErr, c.tlsAt = response.status, nil, time.Now()
			}
		case "schema":
			result.schemaErr, c.schemaErr = response.err, response.err
			if response.err == nil {
				result.schemaLoad = c.tracker.Update(response.samples, time.Now())
			}
		}
	}
	return result
}
