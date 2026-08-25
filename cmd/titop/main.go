package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"titop/internal/monitor"
	"titop/internal/prometheus"
	"titop/internal/terminal"
	"titop/internal/tidbsql"
)

var version = "dev"

type view int

const (
	instances view = iota
	sqlTypes
	schemaLoads
	waits
	tikvThreads
	errorsView
	help
)

func main() {
	var prometheusSpec string
	var mysqlUser, mysqlPassword, mysqlAddress, mysqlTLSCA, mysqlTLSServerName string
	var endpoint, clusterName, clusterLabel, output string
	var mysqlPort int
	var highQPS, highTPS float64
	var interval, timeout, longQueryThreshold, longTxnThreshold time.Duration
	var once, plain, noColor, showVersion, mysqlTLS bool
	flag.StringVar(&prometheusSpec, "prometheus", env("TITOP_PROMETHEUS", ""), "[cluster@]Prometheus address (for example: 127.0.0.1:9090)")
	flag.StringVar(&prometheusSpec, "m", env("TITOP_PROMETHEUS", ""), "shorthand for --prometheus")
	flag.StringVar(&mysqlUser, "u", env("TITOP_MYSQL_USER", ""), "TiDB SQL user (enables active-session SQL view with -p)")
	flag.StringVar(&mysqlUser, "user", env("TITOP_MYSQL_USER", ""), "same as -u")
	flag.StringVar(&mysqlPassword, "p", env("TITOP_MYSQL_PASSWORD", ""), "TiDB SQL password (enables active-session SQL view with -u)")
	flag.StringVar(&mysqlPassword, "password", env("TITOP_MYSQL_PASSWORD", ""), "same as -p")
	flag.IntVar(&mysqlPort, "P", envInt("TITOP_MYSQL_PORT", 4000), "SQL port for auto-discovered TiDB hosts only; do not use with --mysql-address")
	flag.IntVar(&mysqlPort, "port", envInt("TITOP_MYSQL_PORT", 4000), "same as -P (auto-discovered TiDB hosts only)")
	flag.StringVar(&mysqlAddress, "mysql-address", env("TITOP_MYSQL_ADDRESS", ""), "explicit SQL host:port, e.g. F5/VIP f5.example.com:6000; do not use with -P/--port")
	flag.BoolVar(&mysqlTLS, "mysql-tls", false, "encrypt the TiDB SQL connection with TLS")
	flag.StringVar(&mysqlTLSCA, "mysql-tls-ca", env("TITOP_MYSQL_TLS_CA", ""), "CA PEM file for the TiDB SQL TLS connection")
	flag.StringVar(&mysqlTLSServerName, "mysql-tls-server-name", env("TITOP_MYSQL_TLS_SERVER_NAME", ""), "server name verified by the TiDB SQL TLS connection")
	flag.StringVar(&clusterLabel, "cluster-label", env("TITOP_CLUSTER_LABEL", ""), "match the Prometheus tidb_cluster label")
	flag.StringVar(&output, "output", "text", "output format: text or json")
	flag.DurationVar(&interval, "interval", 5*time.Second, "refresh interval")
	flag.DurationVar(&timeout, "timeout", 4*time.Second, "query timeout")
	flag.DurationVar(&longQueryThreshold, "long-query-threshold", 10*time.Second, "running-query duration considered long")
	flag.DurationVar(&longTxnThreshold, "long-txn-threshold", time.Minute, "transaction duration considered long")
	flag.Float64Var(&highQPS, "high-qps", 50000, "QPS threshold for high load")
	flag.Float64Var(&highTPS, "high-tps", 5000, "TPS threshold for high load")
	flag.BoolVar(&once, "once", false, "print one snapshot and exit")
	flag.BoolVar(&plain, "plain", false, "do not clear the terminal or read keys")
	flag.BoolVar(&noColor, "no-color", false, "disable ANSI colors")
	flag.BoolVar(&showVersion, "version", false, "print version")
	flag.Parse()
	if showVersion {
		fmt.Println("titop", version)
		return
	}
	if interval < time.Second {
		fatal("interval must be at least 1s")
	}
	if longQueryThreshold < time.Second || longTxnThreshold < time.Second {
		fatal("long-query-threshold and long-txn-threshold must be at least 1s")
	}
	if highQPS <= 0 || highTPS <= 0 {
		fatal("high-qps and high-tps must be greater than zero")
	}
	if output != "text" && output != "json" {
		fatal("output must be text or json")
	}
	if mysqlPort < 1 || mysqlPort > 65535 {
		fatal("MySQL port must be between 1 and 65535")
	}
	if output == "json" {
		once, plain, noColor = true, true, true
	}
	userSet := flagWasSet("u") || flagWasSet("user") || os.Getenv("TITOP_MYSQL_USER") != ""
	passwordSet := flagWasSet("p") || flagWasSet("password") || os.Getenv("TITOP_MYSQL_PASSWORD") != ""
	if userSet != passwordSet {
		fatal("-u/--user and -p/--password must be provided together to enable SQL diagnostics")
	}
	portSet := flagWasSet("P") || flagWasSet("port") || os.Getenv("TITOP_MYSQL_PORT") != ""
	if !userSet && (mysqlAddress != "" || portSet || mysqlTLS || mysqlTLSCA != "" || mysqlTLSServerName != "") {
		fatal("MySQL connection options require -u/--user and -p/--password")
	}
	if mysqlAddress != "" && portSet {
		fatal("-P/--port cannot be combined with --mysql-address because explicit addresses already include ports")
	}
	clusterName, endpoint, err := parsePrometheusSpec(prometheusSpec)
	if err != nil {
		fatal(err.Error())
	}
	promClient, err := prometheus.New(endpoint, timeout)
	if err != nil {
		fatal(err.Error())
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var sqlClient *tidbsql.Client
	var schemaTracker *tidbsql.SchemaTracker
	if userSet {
		addresses, err := parseSQLAddresses(mysqlAddress)
		if err != nil {
			fatal(err.Error())
		}
		sqlClient, err = tidbsql.New(mysqlUser, mysqlPassword, timeout, tidbsql.Options{
			Addresses: addresses, Port: mysqlPort, TLS: mysqlTLS, TLSCA: mysqlTLSCA, TLSServerName: mysqlTLSServerName,
		})
		if err != nil {
			fatal(err.Error())
		}
		schemaTracker = tidbsql.NewSchemaTracker()
		defer sqlClient.Close()
	}
	keys := make(chan byte, 1)
	if !once && !plain {
		if info, e := os.Stdin.Stat(); e == nil && info.Mode()&os.ModeCharDevice != 0 {
			if state, e := terminal.MakeRaw(os.Stdin); e == nil {
				defer state.Restore()
				go readKeys(keys)
			}
		}
	}
	current, previous, paused, schemaKV := instances, instances, false, false
	color := !noColor && !once && !plain && os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb" && isTerminal(os.Stdout)
	promCollector := monitor.NewCollector(promClient)
	sqlCollector := newSQLCollector(sqlClient, schemaTracker)
	snap := collect(ctx, promCollector, timeout, clusterName, clusterLabel, current, output == "json")
	sqlSnap := sqlCollector.collect(ctx, snap.Instances, timeout, longQueryThreshold, longTxnThreshold, current == schemaLoads || output == "json")
	for {
		if output == "json" {
			writeJSONSnapshot(endpoint, snap, sqlSnap)
		} else {
			draw(endpoint, snap, sqlSnap, sqlClient, current, schemaKV, paused, interval, longQueryThreshold, longTxnThreshold, highQPS, highTPS, plain || once, color)
		}
		if once {
			if len(snap.Errors) > 0 || sqlSnap.hasErrors() {
				os.Exit(1)
			}
			return
		}
		timer := time.NewTimer(interval)
		refresh := false
		select {
		case <-ctx.Done():
			timer.Stop()
			fmt.Println("\nbye")
			return
		case <-timer.C:
			refresh = !paused
		case key := <-keys:
			timer.Stop()
			oldView := current
			switch key {
			case 'q', 'Q':
				return
			case 'h', '?':
				if current == help {
					current = previous
				} else {
					previous, current = current, help
				}
			case 'i', 'I':
				current = instances
			case 's', 'S':
				current = sqlTypes
			case 'l', 'L':
				current = schemaLoads
			case 'o', 'O':
				if current == schemaLoads {
					schemaKV = !schemaKV
				}
			case 'w', 'W':
				current = waits
			case 'k', 'K':
				current = tikvThreads
			case 'e', 'E':
				current = errorsView
			case 'p', 'P':
				paused = !paused
			case ' ':
				refresh = true
			}
			if current != oldView && current != help {
				refresh = true
			}
		}
		if refresh {
			snap = collect(ctx, promCollector, timeout, clusterName, clusterLabel, current, false)
			sqlSnap = sqlCollector.collect(ctx, snap.Instances, timeout, longQueryThreshold, longTxnThreshold, current == schemaLoads)
		}
	}
}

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

func collect(ctx context.Context, collector *monitor.Collector, timeout time.Duration, clusterName, clusterLabel string, current view, all bool) monitor.Snapshot {
	queryCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	options := monitor.CollectOptions{ClusterLabel: clusterLabel}
	options.LogicalOPS = all || current == instances
	options.TiKVThreads = all || current == tikvThreads
	options.SQLTypes = all || current == sqlTypes
	options.Requests = all || (current != sqlTypes && current != schemaLoads && current != errorsView)
	s := collector.Collect(queryCtx, options)
	if clusterName != "" {
		s.ClusterName = clusterName
	}
	return s
}
func readKeys(ch chan<- byte) {
	b := make([]byte, 1)
	for {
		if _, err := os.Stdin.Read(b); err != nil {
			return
		}
		ch <- b[0]
	}
}

func draw(endpoint string, s monitor.Snapshot, sqlSnap sqlSnapshot, sqlClient *tidbsql.Client, v view, schemaKV, paused bool, interval, longQueryThreshold, longTxnThreshold time.Duration, highQPS, highTPS float64, noClear, color bool) {
	width := displayWidth()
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
	fmt.Printf("CLUSTER %-24.24s PROMETHEUS %-38.38s SNAPSHOT %s\n", cluster, endpoint, s.At.Format("2006-01-02 15:04:05"))
	line(width)
	section(color, "CLUSTER ACTIVITY")
	fmt.Printf(" QPS(1m) %s  TPS(1m) %s  P99 %s  CONN %s  ACTIVE %s  ERR/s %s  NODES %s  VERSION %s\n",
		paint(color, workloadColor(s, s.QPS, highQPS), fmt.Sprintf("%9.2f", s.QPS)),
		paint(color, workloadColor(s, s.TPS, highTPS), fmt.Sprintf("%9.2f", s.TPS)),
		paint(color, latencyColor(s.P99), fmt.Sprintf("%9s", duration(s.P99))),
		paint(color, green, fmt.Sprintf("%7.0f", s.Connections)),
		paint(color, green, fmt.Sprintf("%6.0f", s.Active)),
		paint(color, positiveBad(s.ErrorRate), fmt.Sprintf("%7.2f", s.ErrorRate)),
		paint(color, nodeColor(s), fmt.Sprintf("TiDB:%d TiKV:%d PD:%d", s.TiDBUp, s.TiKVUp, s.PDUp)),
		clusterVersionMetric(s.Instances, color))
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
		renderSQLTypes(s.SQLTypes, color)
		if sqlClient != nil {
			line(width)
			renderActiveSessions(sqlSnap.sessions, sqlSnap.sessionErr, sqlClient.Address(), width, color)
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
	fmt.Print("Keys: [i]nstances ti[k]v threads [s]ql types schema [l]oad/m[o]de [w]aits [e]rrors [p]ause [space] refresh [h]elp [q]uit")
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
func renderSQLTypes(rows []monitor.Activity, color bool) {
	section(color, "TOP SQL TYPES")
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
	for i := 0; i < n && i < 15; i++ {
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

func renderActiveSessions(rows []tidbsql.Session, err error, address string, width int, color bool) {
	const fixedWidth = 174
	sqlWidth := width - fixedWidth
	if sqlWidth < 15 {
		sqlWidth = 15
	}
	section(color, "ACTIVE SQL SESSIONS (target "+address+")")
	fmt.Printf(" %-18s %20s %-13s %-16s %-15s %-16s %-8s %-12s %6s %10s %8s %9s %9s %-*s\n",
		"INSTANCE", "ID", "DIGEST_ID", "USER", "HOST", "DB", "COMMAND", "STATE", "TIME", "WIN AVG", "WIN EXEC", "MEM", "DISK", sqlWidth, "SQL")
	if err != nil {
		fmt.Println(paint(color, red, " "+err.Error()))
		return
	}
	if len(rows) == 0 {
		fmt.Println(" (no active SQL sessions)")
		return
	}
	for _, row := range limit(rows, 30) {
		statement := strings.Join(strings.Fields(row.SQL), " ")
		id := fmt.Sprintf("%20.20s", strconv.FormatInt(row.ID, 10))
		if highSessionResources(row) {
			id = paint(color, red+bold, id)
		}
		fmt.Printf(" %-18.18s %s %-13.13s %-16.16s %-15.15s %-16.16s %-8.8s %-12.12s %6.6s %10.10s %8.8s %9.9s %9.9s %-*.*s\n",
			row.Instance, id, digestID(row.Digest), row.User, row.Host, row.Database, row.Command, row.State,
			fmt.Sprintf("%ds", row.Seconds), duration(row.AverageLatency.Seconds()), strconv.FormatInt(row.ExecCount, 10), bytes(float64(row.Memory)), bytes(float64(row.Disk)),
			sqlWidth, sqlWidth, statement)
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

func writeJSONSnapshot(endpoint string, s monitor.Snapshot, sqlSnap sqlSnapshot) {
	type sqlOutput struct {
		Sessions         []tidbsql.Session          `json:"sessions,omitempty"`
		LongQueries      int                        `json:"long_queries"`
		LongTransactions int                        `json:"long_transactions"`
		TLSConfig        string                     `json:"tls_config"`
		SchemaLoad       tidbsql.SchemaLoadSnapshot `json:"schema_load"`
		Errors           map[string]string          `json:"errors,omitempty"`
	}
	errors := make(map[string]string)
	for name, err := range map[string]error{"sessions": sqlSnap.sessionErr, "transactions": sqlSnap.transactionErr, "tls": sqlSnap.tlsErr, "schema": sqlSnap.schemaErr} {
		if err != nil {
			errors[name] = err.Error()
		}
	}
	payload := struct {
		Prometheus string           `json:"prometheus"`
		Snapshot   monitor.Snapshot `json:"snapshot"`
		SQL        sqlOutput        `json:"sql"`
	}{endpoint, s, sqlOutput{sqlSnap.sessions, sqlSnap.longQueries, sqlSnap.longTransactions, sqlSnap.tlsStatus, sqlSnap.schemaLoad, errors}}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(payload); err != nil {
		fmt.Fprintln(os.Stderr, "titop: encode JSON:", err)
	}
}
func limit[T any](v []T, n int) []T {
	if len(v) > n {
		return v[:n]
	}
	return v
}
func line(width int) { fmt.Println(strings.Repeat("-", width)) }
func displayWidth() int {
	width := terminal.Width(os.Stdout)
	if width <= 0 {
		width, _ = strconv.Atoi(os.Getenv("COLUMNS"))
	}
	if width <= 1 {
		return 120
	}
	return width - 1
}

const (
	reset  = "\033[0m"
	bold   = "\033[1m"
	red    = "\033[31m"
	green  = "\033[32m"
	yellow = "\033[33m"
	cyan   = "\033[36m"
)

func paint(enabled bool, code, value string) string {
	if !enabled {
		return value
	}
	return code + value + reset
}
func section(enabled bool, title string) { fmt.Println(paint(enabled, bold+cyan, title)) }
func positiveBad(v float64) string {
	if v > 0 {
		return red
	}
	return green
}
func workloadColor(s monitor.Snapshot, value, threshold float64) string {
	if value < threshold {
		return green
	}
	if s.P99 >= 1 || s.ErrorRate > 0 || tidbCPUSaturated(s.Instances) {
		return red + bold
	}
	return yellow
}
func tidbCPUSaturated(instances []monitor.Instance) bool {
	for _, instance := range instances {
		if instance.Role == "TIDB" && instance.CPU >= .9 {
			return true
		}
	}
	return false
}
func latencyColor(v float64) string {
	if v >= 1 {
		return red
	}
	if v >= .2 {
		return yellow
	}
	return green
}
func cpuColor(v float64) string {
	if v >= .9 {
		return red
	}
	if v >= .7 {
		return yellow
	}
	return green
}
func threadCPUColor(v float64) string {
	if v >= 8 {
		return red
	}
	if v >= 6 {
		return yellow
	}
	return green
}
func status(value string, color bool) string {
	code := yellow
	if value == "UP" {
		code = green
	} else if value == "DOWN" {
		code = red
	}
	return paint(color, code+bold, fmt.Sprintf("%8s", value))
}
func nodeColor(s monitor.Snapshot) string {
	if s.TiDBUp == 0 || s.TiKVUp == 0 || s.PDUp == 0 {
		return red
	}
	return green
}
func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}
func duration(seconds float64) string {
	if seconds <= 0 {
		return "-"
	}
	switch {
	case seconds < 0.000001:
		return fmt.Sprintf("%.2fns", seconds*1e9)
	case seconds < 0.001:
		return fmt.Sprintf("%.2fµs", seconds*1e6)
	case seconds < 1:
		return fmt.Sprintf("%.2fms", seconds*1e3)
	default:
		return fmt.Sprintf("%.2fs", seconds)
	}
}
func compactNumber(v float64) string {
	value, suffix := v, ""
	for _, unit := range []string{"K", "M", "B", "T", "P"} {
		if value < 1000 {
			break
		}
		value /= 1000
		suffix = unit
	}
	if suffix == "" {
		return fmt.Sprintf("%.0f", value)
	}
	return fmt.Sprintf("%.1f%s", value, suffix)
}
func shortElapsed(value time.Duration) string {
	if value < 0 {
		value = 0
	}
	value = value.Round(time.Second)
	if value >= time.Hour {
		return fmt.Sprintf("%dh%02dm", int(value/time.Hour), int(value%time.Hour/time.Minute))
	}
	if value >= time.Minute {
		return fmt.Sprintf("%dm%02ds", int(value/time.Minute), int(value%time.Minute/time.Second))
	}
	return fmt.Sprintf("%ds", int(value/time.Second))
}
func bytes(v float64) string {
	const unit = 1024
	if v < unit {
		return fmt.Sprintf("%.0fB", v)
	}
	div, exp := float64(unit), 0
	for n := v / unit; n >= unit && exp < 4; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.0f%ciB", v/div, "KMGTPE"[exp])
}
func optionalBytes(v float64) string {
	if v <= 0 {
		return "-"
	}
	return bytes(v)
}
func memoryPercent(rss, limit float64, color bool) string {
	if limit <= 0 {
		return fmt.Sprintf("%8s", "-")
	}
	ratio := rss / limit
	code := green
	if ratio >= .9 {
		code = red
	} else if ratio >= .8 {
		code = yellow
	}
	return paint(color, code, fmt.Sprintf("%7.2f%%", ratio*100))
}
func nodeUptime(r monitor.Instance) string {
	if r.Status != "UP" || r.Uptime <= 0 {
		return "-"
	}
	return formatUptime(time.Duration(r.Uptime * float64(time.Second)))
}
func displayVersion(version string) string {
	if version == "" {
		return "-"
	}
	if i := strings.LastIndex(version, "TiDB-"); i >= 0 {
		return version[i+5:]
	}
	return version
}

func formatUptime(d time.Duration) string {
	const (
		day   = 24 * time.Hour
		week  = 7 * day
		month = 30 * day
		year  = 365 * day
	)
	switch {
	case d >= year:
		return fmt.Sprintf("%dy", d/year)
	case d >= month:
		return fmt.Sprintf("%dM", d/month)
	case d >= week:
		return fmt.Sprintf("%dw", d/week)
	case d >= day:
		return fmt.Sprintf("%dd", d/day)
	case d >= time.Hour:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d >= time.Minute:
		return fmt.Sprintf("%dm", d/time.Minute)
	default:
		return fmt.Sprintf("%ds", d/time.Second)
	}
}

func parsePrometheusSpec(spec string) (string, string, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return "", "", fmt.Errorf("--prometheus requires an address, for example: 127.0.0.1:9090")
	}

	cluster, endpoint := "unknown", spec
	if before, after, ok := strings.Cut(spec, "@"); ok {
		cluster, endpoint = strings.TrimSpace(before), strings.TrimSpace(after)
		if cluster == "" || endpoint == "" {
			return "", "", fmt.Errorf("invalid --prometheus value %q", spec)
		}
	}
	if strings.ContainsAny(cluster, " \t\r\n") {
		return "", "", fmt.Errorf("cluster name must not contain whitespace")
	}
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}
	return cluster, endpoint, nil
}

func parseSQLAddresses(value string) ([]string, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	var addresses []string
	seen := make(map[string]bool)
	for _, raw := range strings.Split(value, ",") {
		address := strings.TrimSpace(raw)
		host, port, err := net.SplitHostPort(address)
		if err != nil || strings.Trim(host, "[]") == "" || port == "" {
			return nil, fmt.Errorf("invalid --mysql-address %q; use host:port", address)
		}
		if !seen[address] {
			seen[address] = true
			addresses = append(addresses, address)
		}
	}
	return addresses, nil
}
func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value := os.Getenv(key)
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		fatal(key + " must be an integer")
	}
	return parsed
}
func flagWasSet(name string) bool {
	found := false
	flag.Visit(func(f *flag.Flag) { found = found || f.Name == name })
	return found
}
func fatal(message string) { fmt.Fprintln(os.Stderr, "titop:", message); os.Exit(2) }
