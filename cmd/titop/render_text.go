package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"titop/internal/monitor"
	"titop/internal/tidbsql"
)

func draw(endpoint string, s monitor.Snapshot, sqlSnap sqlSnapshot, sqlClient *tidbsql.Client, v view, schemaKV, paused bool, interval, longQueryThreshold, longTxnThreshold time.Duration, highQPS, highTPS float64, noClear, color bool) {
	width := displayWidth()
	height := displayHeight()
	if !noClear {
		fmt.Print("\033[H\033[2J")
	}
	state := fmt.Sprintf("LIVE/%s", interval)
	if paused {
		state = "PAUSED"
	}
	stateColor := green
	if paused {
		stateColor = yellow
	}
	fmt.Printf("%s %s  TiDB near real-time monitor  [%s]\n", paint(color, bold+cyan, "TiTop"), version, paint(color, stateColor, state))
	cluster := s.ClusterName
	if cluster == "" {
		cluster = "unknown"
	}
	if width < 100 {
		fmt.Printf("CLUSTER %-24.24s SNAPSHOT %s\n", cluster, s.At.Format("2006-01-02 15:04:05"))
		fmt.Printf("PROMETHEUS %.*s\n", max(10, width-12), endpoint)
	} else {
		fmt.Printf("CLUSTER %-24.24s PROMETHEUS %-38.38s SNAPSHOT %s\n", cluster, endpoint, s.At.Format("2006-01-02 15:04:05"))
	}
	line(width)
	section(color, "CLUSTER ACTIVITY")
	if width < 140 {
		fmt.Printf(" QPS(1m) %s  TPS(1m) %s  P99 %s  ERR/s %s\n",
			paint(color, workloadColor(s, s.QPS, highQPS), fmt.Sprintf("%9.2f", s.QPS)),
			paint(color, workloadColor(s, s.TPS, highTPS), fmt.Sprintf("%9.2f", s.TPS)),
			paint(color, latencyColor(s.P99), fmt.Sprintf("%9s", duration(s.P99))),
			paint(color, positiveBad(s.ErrorRate), fmt.Sprintf("%7.2f", s.ErrorRate)))
		fmt.Printf(" CONN %s  ACTIVE %s  NODES %s\n",
			paint(color, green, fmt.Sprintf("%7.0f", s.Connections)), paint(color, green, fmt.Sprintf("%6.0f", s.Active)),
			paint(color, nodeColor(s), fmt.Sprintf("TiDB:%d TiKV:%d PD:%d", s.TiDBUp, s.TiKVUp, s.PDUp)))
		fmt.Printf(" VERSION %s\n", clusterVersionMetric(s.Instances, color))
	} else {
		fmt.Printf(" QPS(1m) %s  TPS(1m) %s  P99 %s  CONN %s  ACTIVE %s  ERR/s %s  NODES %s  VERSION %s\n",
			paint(color, workloadColor(s, s.QPS, highQPS), fmt.Sprintf("%9.2f", s.QPS)),
			paint(color, workloadColor(s, s.TPS, highTPS), fmt.Sprintf("%9.2f", s.TPS)),
			paint(color, latencyColor(s.P99), fmt.Sprintf("%9s", duration(s.P99))),
			paint(color, green, fmt.Sprintf("%7.0f", s.Connections)),
			paint(color, green, fmt.Sprintf("%6.0f", s.Active)),
			paint(color, positiveBad(s.ErrorRate), fmt.Sprintf("%7.2f", s.ErrorRate)),
			paint(color, nodeColor(s), fmt.Sprintf("TiDB:%d TiKV:%d PD:%d", s.TiDBUp, s.TiKVUp, s.PDUp)),
			clusterVersionMetric(s.Instances, color))
	}
	fmt.Printf(" LONG QUERY (>=%s) %s  LONG TXN (>=%s) %s  CLUSTER TLS CFG %s\n",
		shortThreshold(longQueryThreshold), sqlMetric(sqlClient != nil && sqlSnap.sessionErr == nil, sqlSnap.longQueries, color),
		shortThreshold(longTxnThreshold), sqlMetric(sqlClient != nil && sqlSnap.transactionErr == nil, sqlSnap.longTransactions, color),
		clusterTLSMetric(sqlClient != nil && sqlSnap.tlsErr == nil, sqlSnap.tlsStatus, color))
	line(width)
	if v != sqlTypes && v != schemaLoads {
		renderRequests("TOP 5 TiKV CLIENT REQUEST LOAD", limit(s.Requests, 5), color)
		line(width)
	}
	switch v {
	case help:
		renderHelp(color)
	case sqlTypes:
		layoutHeight := height
		if width < 100 && layoutHeight > 0 {
			layoutHeight -= 3
		} else if width < 140 && layoutHeight > 0 {
			layoutHeight -= 2
		}
		typeRows, sessionRows := sqlPageLimits(layoutHeight)
		renderSQLTypes(s.SQLTypes, width, typeRows, color)
		if sqlClient != nil {
			line(width)
			renderActiveSessions(sqlSnap.sessions, sqlSnap.sessionErr, sqlClient.Address(), width, sessionRows, color)
		}
	case schemaLoads:
		renderSchemaLoad(sqlSnap.schemaLoad, sqlSnap.schemaErr, sqlClient, schemaKV, color)
	case waits:
		renderRequests("TiKV CLIENT REQUEST LOAD", s.Requests, color)
	case tikvThreads:
		renderTiKV(s.TiKVs, color)
	case errorsView:
		renderErrors(s, sqlSnap, color)
	default:
		renderInstances(s.Instances, width, color)
	}
	line(width)
	if width < 120 {
		fmt.Print("Keys: [i] [k] [s] [l]/[o] [w] [e] [p] [space] [h] [q]")
	} else {
		fmt.Print("Keys: [i]nstances ti[k]v threads [s]ql types schema [l]oad/m[o]de [w]aits [e]rrors [p]ause [space] refresh [h]elp [q]uit")
	}
	warnings := len(s.Errors) + sqlSnap.errorCount()
	if warnings > 0 {
		fmt.Print(paint(color, red+bold, fmt.Sprintf("  WARN:%d", warnings)))
	}
	fmt.Println()
}

func renderInstances(rows []monitor.Instance, width int, color bool) {
	section(color, "ALL CLUSTER NODES (DOWN first, then CPU descending)")
	if width < 120 {
		fmt.Printf(" %-19s %6s %8s %9s %7s %9s %9s\n", "INSTANCE", "ROLE", "STATUS", "QPS", "ACTIVE", "CPU", "RSS")
		if len(rows) == 0 {
			fmt.Println(" (no TiDB instance metrics returned)")
		}
		for _, r := range rows {
			fmt.Printf(" %-19.19s %6s %s %s %7.0f %s %9s\n", r.Name, r.Role, status(r.Status, color), instanceQPS(r, color), r.Active,
				paint(color, cpuColor(r.CPU), fmt.Sprintf("%8.2f%%", r.CPU*100)), bytes(r.Memory))
		}
		return
	}
	fmt.Printf(" %-19s %6s %8s %10s %9s %7s %7s %9s %9s %9s %9s %10s %11s\n", "INSTANCE", "ROLE", "STATUS", "UPTIME", "QPS", "CONN", "ACTIVE", "CPU", "RSS", "HOST MEM", "RSS/HOST%", "READ CMD/s", "WRITE CMD/s")
	if len(rows) == 0 {
		fmt.Println(" (no TiDB instance metrics returned)")
	}
	for _, r := range rows {
		fmt.Printf(" %-19.19s %6s %s %10s %s %7.0f %7.0f %s %9s %9s %s %10s %11s\n", r.Name, r.Role, status(r.Status, color), nodeUptime(r),
			instanceQPS(r, color), r.Connections, r.Active,
			paint(color, cpuColor(r.CPU), fmt.Sprintf("%8.2f%%", r.CPU*100)), bytes(r.Memory), optionalBytes(r.HostMemory), memoryPercent(r.Memory, r.HostMemory, color),
			logicalOPS(r, r.LogicalReads, color), logicalOPS(r, r.LogicalWrites, color))
	}
}

func instanceQPS(row monitor.Instance, color bool) string {
	if row.Role != "TIDB" {
		return fmt.Sprintf("%9s", "-")
	}
	return paint(color, green, fmt.Sprintf("%9.2f", row.QPS))
}

func clusterVersionMetric(rows []monitor.Instance, color bool) string {
	value, available, consistent := clusterVersion(rows)
	if !available {
		return "N/A"
	}
	if !consistent {
		return paint(color, red+bold, value)
	}
	return paint(color, green, value)
}

func clusterVersion(rows []monitor.Instance) (value string, available, consistent bool) {
	versions := make(map[string]string)
	missing := false
	for _, row := range rows {
		if row.Role != "TIDB" && row.Role != "TIKV" && row.Role != "PD" {
			continue
		}
		version := displayVersion(strings.TrimSpace(row.Version))
		if version == "" || version == "-" {
			missing = true
			continue
		}
		normalized := strings.TrimPrefix(strings.ToLower(version), "v")
		versions[normalized] = version
	}
	if len(versions) > 1 {
		return "MIXED", true, false
	}
	if len(versions) == 0 || missing {
		return "N/A", false, false
	}
	for _, version := range versions {
		return version, true, true
	}
	return "N/A", false, false
}

func logicalOPS(r monitor.Instance, value float64, color bool) string {
	if r.Role != "TIKV" || !r.LogicalOPSAvailable {
		return fmt.Sprintf("%10s", "-")
	}
	return paint(color, green, fmt.Sprintf("%10.2f", value))
}
func renderTiKV(rows []monitor.TiKVInstance, color bool) {
	section(color, "ALL TiKV INSTANCES / THREAD POOL CPU")
	fmt.Printf(" %-32s %8s %11s %11s %11s %11s %11s %11s\n",
		"INSTANCE", "STATUS", "UNI READ", "RAFT STORE", "ASYNC APPLY", "GRPC POLL", "STOR READ", "GC WORKER")
	if len(rows) == 0 {
		fmt.Println(" (no TiKV metrics returned)")
	}
	for _, r := range rows {
		fmt.Printf(" %-32.32s %s %s %s %s %s %s %s\n", r.Name, status(r.Status, color),
			threadCPU(r.UnifiedReadCPU, color), threadCPU(r.RaftStoreCPU, color), threadCPU(r.AsyncApplyCPU, color),
			threadCPU(r.GRPCPollCPU, color), threadCPU(r.StorageReadCPU, color), threadCPU(r.GCWorkerCPU, color))
	}
}
func threadCPU(value float64, color bool) string {
	return paint(color, threadCPUColor(value), fmt.Sprintf("%10.2f%%", value*100))
}
func renderSQLTypes(rows []monitor.Activity, width, maxRows int, color bool) {
	section(color, "TOP SQL TYPES")
	if width < 120 {
		fmt.Printf(" %-32s %12s\n", "SQL TYPE", "QPS")
		if len(rows) == 0 {
			fmt.Println(" (no SQL type metrics returned)")
			return
		}
		for _, row := range limit(rows, maxRows) {
			fmt.Printf(" %-32.32s %s\n", row.Name, paint(color, green, fmt.Sprintf("%12.2f", row.Value)))
		}
		return
	}
	dml, ddl, admin, other := splitSQLTypes(rows)
	fmt.Printf(" %-17s %8s | %-17s %8s | %-17s %8s | %-17s %8s\n", "DML / TXN", "QPS", "DDL", "QPS", "ADMIN", "QPS", "OTHER", "QPS")
	n := len(dml)
	if len(ddl) > n {
		n = len(ddl)
	}
	if len(admin) > n {
		n = len(admin)
	}
	if len(other) > n {
		n = len(other)
	}
	if n == 0 {
		fmt.Println(" (no SQL type metrics returned)")
		return
	}
	for i := 0; i < n && i < maxRows; i++ {
		dmlName, dmlValue := "", strings.Repeat(" ", 8)
		ddlName, ddlValue := "", strings.Repeat(" ", 8)
		adminName, adminValue := "", strings.Repeat(" ", 8)
		otherName, otherValue := "", strings.Repeat(" ", 8)
		if i < len(dml) {
			dmlName = dml[i].Name
			dmlValue = paint(color, green, fmt.Sprintf("%8.2f", dml[i].Value))
		}
		if i < len(ddl) {
			ddlName = ddl[i].Name
			ddlValue = paint(color, green, fmt.Sprintf("%8.2f", ddl[i].Value))
		}
		if i < len(admin) {
			adminName = admin[i].Name
			adminValue = paint(color, green, fmt.Sprintf("%8.2f", admin[i].Value))
		}
		if i < len(other) {
			otherName = other[i].Name
			otherValue = paint(color, green, fmt.Sprintf("%8.2f", other[i].Value))
		}
		fmt.Printf(" %-17.17s %s | %-17.17s %s | %-17.17s %s | %-17.17s %s\n",
			dmlName, dmlValue, ddlName, ddlValue, adminName, adminValue, otherName, otherValue)
	}
}

func splitSQLTypes(rows []monitor.Activity) (dml, ddl, admin, other []monitor.Activity) {
	for _, row := range rows {
		name := strings.ToLower(strings.NewReplacer("_", "", "-", "", " ", "").Replace(row.Name))
		switch name {
		case "select", "insert", "insertselect", "update", "delete", "replace", "load", "loaddata", "begin", "starttransaction", "commit", "rollback", "savepoint", "prepare", "execute":
			dml = append(dml, row)
		case "ddl", "createdatabase", "dropdatabase", "createtable", "droptable", "altertable", "truncatetable", "createindex", "dropindex", "createsequence", "dropsequence", "altersequence", "createview", "dropview", "rename", "recover", "flashback":
			ddl = append(ddl, row)
		case "show", "grant", "revoke", "createuser", "alteruser", "dropuser", "setpassword", "setrole", "explain", "explainsql", "desc", "desctable", "describe", "set", "use", "analyze", "analyzetable", "flush", "kill", "admin":
			admin = append(admin, row)
		default:
			other = append(other, row)
		}
	}
	return dml, ddl, admin, other
}

func renderActiveSessions(rows []tidbsql.Session, err error, address string, width, maxRows int, color bool) {
	section(color, "ACTIVE SQL SESSIONS (target "+address+")")
	if err != nil {
		fmt.Println(paint(color, red, " "+err.Error()))
		return
	}
	if len(rows) == 0 {
		fmt.Println(" (no active SQL sessions)")
		return
	}
	if width >= 190 {
		renderActiveSessionsWide(rows, width, maxRows, color)
		return
	}
	renderActiveSessionsCompact(rows, width, maxRows, color)
}

func renderActiveSessionsWide(rows []tidbsql.Session, width, maxRows int, color bool) {
	const fixedWidth = 174
	sqlWidth := width - fixedWidth
	if sqlWidth < 15 {
		sqlWidth = 15
	}
	fmt.Printf(" %-18s %20s %-13s %-16s %-15s %-16s %-8s %-12s %6s %10s %8s %9s %9s %-*s\n",
		"INSTANCE", "ID", "DIGEST_ID", "USER", "HOST", "DB", "COMMAND", "STATE", "TIME", "WIN AVG", "WIN EXEC", "MEM", "DISK", sqlWidth, "SQL")
	for _, row := range limit(rows, maxRows) {
		statement := strings.Join(strings.Fields(row.SQL), " ")
		id := fmt.Sprintf("%20.20s", strconv.FormatInt(row.ID, 10))
		if highSessionResources(row) {
			id = paint(color, red+bold, id)
		}
		fmt.Printf(" %-18.18s %s %-13.13s %s %s %s %s %s %6.6s %10.10s %8.8s %9.9s %9.9s %s\n",
			row.Instance, id, digestID(row.Digest), fitDisplay(row.User, 16), fitDisplay(row.Host, 15), fitDisplay(row.Database, 16), fitDisplay(row.Command, 8), fitDisplay(row.State, 12),
			fmt.Sprintf("%ds", row.Seconds), duration(row.AverageLatency.Seconds()), strconv.FormatInt(row.ExecCount, 10), bytes(float64(row.Memory)), bytes(float64(row.Disk)),
			fitDisplay(statement, sqlWidth))
	}
}

func renderActiveSessionsCompact(rows []tidbsql.Session, width, maxRows int, color bool) {
	if width < 100 {
		sqlWidth := max(10, width-36)
		fmt.Printf(" %12s %-12s %6s %-*s\n", "ID", "USER", "TIME", sqlWidth, "SQL")
		for _, row := range limit(rows, maxRows) {
			id := fmt.Sprintf("%12.12s", strconv.FormatInt(row.ID, 10))
			if highSessionResources(row) {
				id = paint(color, red+bold, id)
			}
			statement := strings.Join(strings.Fields(row.SQL), " ")
			fmt.Printf(" %s %s %6.6s %s\n", id, fitDisplay(row.User, 12), fmt.Sprintf("%ds", row.Seconds), fitDisplay(statement, sqlWidth))
		}
		return
	}
	const fixedWidth = 72
	sqlWidth := max(10, width-fixedWidth)
	fmt.Printf(" %12s %-13s %-12s %-12s %6s %9s %-*s\n", "ID", "DIGEST_ID", "USER", "DB", "TIME", "MEM", sqlWidth, "SQL")
	for _, row := range limit(rows, maxRows) {
		id := fmt.Sprintf("%12.12s", strconv.FormatInt(row.ID, 10))
		if highSessionResources(row) {
			id = paint(color, red+bold, id)
		}
		statement := strings.Join(strings.Fields(row.SQL), " ")
		fmt.Printf(" %s %-13.13s %s %s %6.6s %9.9s %s\n",
			id, digestID(row.Digest), fitDisplay(row.User, 12), fitDisplay(row.Database, 12), fmt.Sprintf("%ds", row.Seconds), bytes(float64(row.Memory)), fitDisplay(statement, sqlWidth))
	}
}

func renderSchemaLoad(snapshot tidbsql.SchemaLoadSnapshot, err error, client *tidbsql.Client, kv bool, color bool) {
	mode, order := "OVERVIEW", "TIME LOAD"
	if kv {
		mode, order = "KV", "TOTAL KEYS/s"
	}
	title := "SCHEMA LOAD / " + mode
	if client != nil && client.Address() != "" {
		title += " (target " + client.Address() + ")"
	}
	fmt.Print(paint(color, bold+cyan, title))
	if client == nil {
		fmt.Println()
		fmt.Println(" (requires TiDB SQL credentials: provide -u and -p)")
		return
	}
	if err != nil {
		fmt.Println()
		fmt.Println(paint(color, red, " "+err.Error()))
		return
	}
	if snapshot.Baseline {
		fmt.Println()
		fmt.Println(" (baseline established; load appears after the next refresh)")
		return
	}
	status := fmt.Sprintf("  INTERVAL %s  ORDER BY %s", shortElapsed(snapshot.Interval), order)
	if snapshot.Reset {
		status += paint(color, yellow, "  RESET DETECTED")
	}
	fmt.Println(status)
	if kv {
		renderSchemaKV(snapshot, color)
		return
	}
	renderSchemaOverview(snapshot, color)
}

func renderSchemaOverview(snapshot tidbsql.SchemaLoadSnapshot, color bool) {
	fmt.Printf(" %-24s %9s %9s %11s %11s %8s %8s %12s %12s %13s %12s %12s\n",
		"SCHEMA", "QPS", "WRITE QPS", "AVG LAT", "TIME LOAD", "ERR/s", "ERR%",
		"PROC KEYS/s", "WRITE KEYS/s", "AFFECT ROWS/s", "AVG MEM/EXEC", "AVG DISK/EXEC")
	if len(snapshot.Rows) == 0 {
		fmt.Println(" (no schema activity during this interval)")
		return
	}
	seconds := snapshot.Interval.Seconds()
	for _, row := range limit(snapshot.Rows, 20) {
		averageMemory, averageDisk := 0.0, 0.0
		if row.Interval.Executions > 0 {
			averageMemory = row.Interval.Memory / row.Interval.Executions
			averageDisk = row.Interval.Disk / row.Interval.Executions
		}
		fmt.Printf(" %-24.24s %s %s %s %s %s %s %12s %12s %13s %12s %12s\n",
			row.Schema,
			paint(color, green, fmt.Sprintf("%9.2f", row.QPS)),
			paint(color, green, fmt.Sprintf("%9.2f", row.WriteQPS)),
			paint(color, latencyColor(row.AverageLatency.Seconds()), fmt.Sprintf("%11s", duration(row.AverageLatency.Seconds()))),
			paint(color, yellow, fmt.Sprintf("%9.2fs/s", row.TimeLoad)),
			paint(color, positiveBad(row.Interval.Errors), fmt.Sprintf("%8s", compactNumber(row.Interval.Errors/seconds))),
			paint(color, positiveBad(row.ErrorRate), fmt.Sprintf("%7.2f%%", row.ErrorRate*100)),
			compactNumber(row.Interval.ProcessedKeys/seconds), compactNumber(row.Interval.WriteKeys/seconds),
			compactNumber(row.Interval.AffectedRows/seconds), bytes(averageMemory), bytes(averageDisk))
	}
}

func renderSchemaKV(snapshot tidbsql.SchemaLoadSnapshot, color bool) {
	fmt.Printf(" %-24s %13s %12s %9s %11s %10s %10s %12s %12s %11s\n",
		"SCHEMA", "TOTAL KEYS/s", "PROC KEYS/s", "MVCC AMP", "COP TASK/s", "COP/EXEC",
		"BACKOFF/s", "WRITE KEYS/s", "WRITE SIZE/s", "TXN RETRY/s")
	if len(snapshot.Rows) == 0 {
		fmt.Println(" (no schema activity during this interval)")
		return
	}
	seconds := snapshot.Interval.Seconds()
	rows := append([]tidbsql.SchemaLoad(nil), snapshot.Rows...)
	sort.Slice(rows, func(i, j int) bool {
		return rows[i].Interval.TotalKeys > rows[j].Interval.TotalKeys
	})
	for _, row := range limit(rows, 20) {
		mvccAmp, copPerExec := 0.0, 0.0
		mvccText, copText := "-", "-"
		if row.Interval.ProcessedKeys > 0 {
			mvccAmp = row.Interval.TotalKeys / row.Interval.ProcessedKeys
			mvccText = fmt.Sprintf("%.2fx", mvccAmp)
		}
		if row.Interval.Executions > 0 {
			copPerExec = row.Interval.CopTasks / row.Interval.Executions
			copText = fmt.Sprintf("%.2f", copPerExec)
		}
		backoffRate := row.Interval.Backoffs / seconds
		retryRate := row.Interval.TxnRetries / seconds
		fmt.Printf(" %-24.24s %s %s %s %s %s %s %s %s %s\n",
			row.Schema,
			paint(color, green, fmt.Sprintf("%13s", compactNumber(row.Interval.TotalKeys/seconds))),
			paint(color, green, fmt.Sprintf("%12s", compactNumber(row.Interval.ProcessedKeys/seconds))),
			paint(color, mvccAmplificationColor(mvccAmp), fmt.Sprintf("%9s", mvccText)),
			paint(color, green, fmt.Sprintf("%11s", compactNumber(row.Interval.CopTasks/seconds))),
			paint(color, copPerExecutionColor(copPerExec), fmt.Sprintf("%10s", copText)),
			paint(color, eventRateColor(backoffRate, 10), fmt.Sprintf("%10s", compactNumber(backoffRate))),
			paint(color, green, fmt.Sprintf("%12s", compactNumber(row.Interval.WriteKeys/seconds))),
			paint(color, green, fmt.Sprintf("%12s", bytes(row.Interval.WriteSize/seconds))),
			paint(color, eventRateColor(retryRate, 1), fmt.Sprintf("%11s", compactNumber(retryRate))))
	}
}

func mvccAmplificationColor(value float64) string {
	if value >= 10 {
		return red + bold
	}
	if value >= 2 {
		return yellow
	}
	return green
}

func copPerExecutionColor(value float64) string {
	if value >= 1000 {
		return red + bold
	}
	if value >= 100 {
		return yellow
	}
	return green
}

func eventRateColor(value, redAt float64) string {
	if value >= redAt {
		return red + bold
	}
	if value > 0 {
		return yellow
	}
	return green
}

func digestID(digest string) string {
	if digest == "" {
		return "-"
	}
	const alphabet = "0123456789abcdfghjkmnpqrstuvwxyz"
	sum := sha256.Sum256([]byte(digest))
	value := binary.BigEndian.Uint64(sum[:8])
	id := [13]byte{}
	for i := len(id) - 1; i >= 0; i-- {
		id[i] = alphabet[value&31]
		value >>= 5
	}
	return string(id[:])
}

func highSessionResources(row tidbsql.Session) bool {
	const (
		memoryAlert = 100 * 1024 * 1024
		diskAlert   = 1024 * 1024 * 1024
	)
	return row.Memory >= memoryAlert || row.Disk >= diskAlert
}

func longQueryCount(rows []tidbsql.Session, threshold time.Duration) int {
	count := 0
	for _, row := range rows {
		if time.Duration(row.Seconds)*time.Second >= threshold {
			count++
		}
	}
	return count
}

func sqlMetric(available bool, value int, color bool) string {
	if !available {
		return paint(color, yellow, fmt.Sprintf("%5s", "N/A"))
	}
	code := green
	if value > 0 {
		code = red + bold
	}
	return paint(color, code, fmt.Sprintf("%5d", value))
}

func clusterTLSMetric(available bool, status string, color bool) string {
	if !available {
		return fmt.Sprintf("%-12s", "N/A")
	}
	code := yellow
	switch status {
	case "CONFIGURED":
		code = green
	case "EMPTY":
		code = red + bold
	}
	return paint(color, code, fmt.Sprintf("%-12s", status))
}

func shortThreshold(value time.Duration) string {
	if value%time.Minute == 0 {
		return fmt.Sprintf("%dm", value/time.Minute)
	}
	return fmt.Sprintf("%ds", value/time.Second)
}
func renderRequests(title string, rows []monitor.RequestStat, color bool) {
	section(color, title)
	fmt.Printf(" %-30s %12s %12s %12s %14s\n", "REQUEST TYPE", "OPS/s", "AVG LAT", "P99 LAT", "TIME LOAD")
	if len(rows) == 0 {
		fmt.Println(" (no TiKV client request metrics returned)")
	}
	for _, r := range rows {
		fmt.Printf(" %-30.30s %s %s %s %s\n", r.Name,
			paint(color, green, fmt.Sprintf("%12.2f", r.OPS)),
			paint(color, latencyColor(r.Average), fmt.Sprintf("%12s", duration(r.Average))),
			paint(color, latencyColor(r.P99), fmt.Sprintf("%12s", duration(r.P99))),
			paint(color, yellow, fmt.Sprintf("%12s/s", duration(r.Load))))
	}
}
func renderHelp(color bool) {
	section(color, "INTERACTIVE HELP")
	fmt.Println(" i  All cluster nodes        s  SQL types / active sessions")
	fmt.Println(" l  Schema load              o  Schema overview/KV mode")
	fmt.Println(" k  TiKV thread-pool CPU")
	fmt.Println(" w  TiKV request-time view")
	fmt.Println(" e  Collection errors and stale metrics")
	fmt.Println(" p  Pause/resume automatic refresh")
	fmt.Println(" Space  Refresh immediately  h/?  Toggle this help     q  Quit")
	fmt.Println(" Prometheus queries are independent; missing metrics appear as warnings.")
}

func renderErrors(s monitor.Snapshot, sqlSnap sqlSnapshot, color bool) {
	section(color, "COLLECTION ERRORS / STALE DATA")
	if len(s.Errors) == 0 && !sqlSnap.hasErrors() {
		fmt.Println(" (no collection errors)")
	}
	for _, err := range s.Errors {
		fmt.Println(paint(color, red, " PROMETHEUS  "+err))
	}
	for name, at := range s.Stale {
		fmt.Printf(" %-12s %-24s last successful sample %s\n", "STALE", name, at.Format("2006-01-02 15:04:05"))
	}
	for _, item := range []struct {
		name string
		err  error
	}{{"ACTIVE SQL", sqlSnap.sessionErr}, {"LONG TXN", sqlSnap.transactionErr}, {"CLUSTER TLS", sqlSnap.tlsErr}, {"SCHEMA LOAD", sqlSnap.schemaErr}} {
		if item.err != nil {
			fmt.Println(paint(color, red, fmt.Sprintf(" SQL %-12s %v", item.name, item.err)))
		}
	}
}
