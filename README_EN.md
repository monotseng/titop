# TiTop

**English** | [简体中文](README.md)

TiTop is a lightweight, near-real-time terminal monitor for TiDB clusters, inspired by the workflow of `oratop`. It queries Prometheus directly and can optionally connect to a TiDB SQL endpoint to provide active-session, long-transaction, and cluster TLS diagnostics.

Live monitoring requires Prometheus and optionally uses SQL credentials. ASH recording requires SQL credentials and can run without Prometheus.

> [!IMPORTANT]
> Live monitoring can run without TiDB credentials. When SQL-enhanced diagnostics are enabled, use a dedicated least-privilege account that can read only the required diagnostic system tables; no application-data write or administrative privileges are needed.

## Features

- Cluster activity: QPS, transaction completion rate (TPS), P99 latency, connections, active sessions, errors, and TiDB/TiKV/PD availability.
- Current diagnostics: long-running queries, long transactions, and inter-component TLS status.
- Node view: role, status, version, uptime, QPS, connections, CPU, RSS, host memory, and TiKV read/write command rates.
- TiKV request view: OPS, average latency, P99 latency, and accumulated time load per second.
- TiKV thread pools: Unified Read, Raft Store, Async Apply, gRPC Poll, Storage Read, and GC Worker CPU.
- SQL type view: DML/transaction, DDL, administration, and other statements in four columns.
- Active SQL sessions: instance, connection ID, compact `DIGEST_ID`, user, host, database, command, state, elapsed time, current-window summary statistics, memory, disk spill, and SQL text.
- Interactive operation: page switching, pause/resume, immediate refresh, plain output, and one-shot snapshots.

## Requirements

- Linux for interactive TTY mode. Other platforms can use `--once` or `--plain`.
- Go 1.23 or newer when building from source.
- Network access to the Prometheus HTTP API.
- Optional access to auto-discovered SQL port `4000` or the supplied `--mysql-address`.

By default TiTop takes UP TiDB hosts from Prometheus and uses `4000` as the SQL port for those hosts. If all auto-discovered TiDB hosts listen on another SQL port, such as `4400`, use `-P 4400`.

`-P/--port` applies only to auto-discovered TiDB hosts. If the connection entry point is an F5, VIP, proxy, or Kubernetes Service, use its complete address, for example `--mysql-address f5.example.com:6000`. The backend TiDB server may still listen on `4000`, while TiTop connects to the F5 listener on `6000`. Because `--mysql-address` already contains a port, it cannot be combined with `-P/--port`.

## Quick Start

### Prometheus only

```bash
./titop --prometheus 10.0.0.10:9090
```

The scheme defaults to HTTP when omitted. These commands are equivalent:

```bash
./titop -m 10.0.0.10:9090
./titop -m http://10.0.0.10:9090
```

Optionally prepend a display name for the cluster:

```bash
./titop -m production@http://10.0.0.10:9090
```

When omitted, the cluster name is displayed as `unknown`. The name is display-only. With a shared Prometheus, pass `--cluster-label production` separately to add `tidb_cluster="production"` to every TiDB metric selector.

### SQL-enhanced diagnostics

```bash
./titop -m production@10.0.0.10:9090 -u monitor -p 'password'
```

Environment variables are recommended to keep credentials out of shell history and process arguments:

```bash
export TITOP_PROMETHEUS=production@http://10.0.0.10:9090
export TITOP_MYSQL_USER=monitor
export TITOP_MYSQL_PASSWORD='password'
./titop
```

For clusters that require encrypted SQL connections, specify an address and CA:

```bash
./titop -m production@10.0.0.10:9090 -u monitor \
  --mysql-address tidb.example.com:4000 --mysql-tls \
  --mysql-tls-ca /etc/titop/ca.pem --mysql-tls-server-name tidb.example.com
```

`-u` and `-p` must be supplied together. The monitoring account must be able to read:

- `INFORMATION_SCHEMA.CLUSTER_PROCESSLIST`
- `INFORMATION_SCHEMA.CLUSTER_STATEMENTS_SUMMARY`
- `INFORMATION_SCHEMA.CLUSTER_TIDB_TRX`
- `INFORMATION_SCHEMA.CLUSTER_CONFIG`

> [!WARNING]
> **Do not run TiTop as `root` or with another highly privileged administrative account.** Create a dedicated read-only monitoring account so that exposed credentials, accidental operations, or a compromised runtime environment cannot put the entire cluster at risk.

Viewing other users' active sessions also requires TiDB's global `PROCESS` privilege. Without it, `CLUSTER_PROCESSLIST` normally shows only the monitoring account's own sessions and `LONG QUERY` can misleadingly appear as zero. Exact privileges vary by TiDB version and policy. Do not grant `SUPER`, DDL, DML, user-management, or grant-management privileges, and verify that the account cannot modify application data or cluster configuration.

## Overnight ASH recording

Set `TITOP_MYSQL_USER` and `TITOP_MYSQL_PASSWORD` for an account that can see the target sessions. Use a direct SQL address as below or replace it with `-m` for Prometheus discovery.

```bash
nohup ./bin/titop --ash --mysql-address tidb.example.com:4000 \
  --ash-window "01:00-06:00" --ash-interval 5s --ash-dir ./ash \
  > titop-ash.log 2>&1 &
```

- `--ash` runs without a UI. The current or next window uses host local time and ends automatically. Overnight windows such as `23:00-06:00` work with optional daily `--ash-repeat`.
- Use `--ash-window "2026-12-17 01:00:00,2026-12-17 06:00:00"` for specific dates. Omit the window for continuous recording with midnight rotation.
- `--ash-interval` defaults to 5s, minimum 1s. Check the log for failed samples and retries. Idle samples produce no rows. Short statements can be missed and row counts measure samples.
- `--ash-dir` defaults to `./ash`. Manage retention manually. Each window produces UTF-8 BOM CSV files named by actual start time.
- `ash_YYYYMMDD_HHMMSS.csv` has one row per active session per sample, with full digest, elapsed seconds and memory/disk in MiB. Import SESSION_ID and SQL_DIGEST as text in Excel.
- `sql_YYYYMMDD_HHMMSS.csv` stores the first nonempty SQL sample per nonempty SQL_DIGEST, replacing tabs and line breaks with spaces. Samples can contain sensitive values. Use `--ash-no-sql` to omit this file.

## Command-line Options

| Option | Default | Description |
| --- | ---: | --- |
| `--prometheus` | `TITOP_PROMETHEUS` | `[cluster@]Prometheus-address`, as a URL or `IP:port` |
| `-m` | same | Shorthand for `--prometheus` |
| `-u` / `--user` | `TITOP_MYSQL_USER` | TiDB SQL user |
| `-p` / `--password` | `TITOP_MYSQL_PASSWORD` | TiDB SQL password |
| `-P` / `--port` | `TITOP_MYSQL_PORT` or `4000` | SQL port used with auto-discovered TiDB hosts |
| `--mysql-address` | auto-discovered `:4000` | Comma-separated TiDB SQL `host:port` addresses |
| `--mysql-tls` | `false` | Enable TiDB SQL TLS |
| `--mysql-tls-ca` | `TITOP_MYSQL_TLS_CA` | SQL TLS CA PEM file |
| `--mysql-tls-server-name` | `TITOP_MYSQL_TLS_SERVER_NAME` | Server name verified by SQL TLS |
| `--cluster-label` | `TITOP_CLUSTER_LABEL` | Match the Prometheus `tidb_cluster` label |
| `--output` | `text` | `text` or `json`; JSON is a one-shot snapshot |
| `--interval` | `5s` | Refresh interval; minimum 1 second |
| `--timeout` | `4s` | Timeout for one Prometheus/SQL collection cycle |
| `--long-query-threshold` | `10s` | Long-running query threshold |
| `--long-txn-threshold` | `1m` | Long transaction threshold |
| `--high-qps` | `50000` | High-QPS threshold |
| `--high-tps` | `5000` | High-TPS threshold |
| `--once` | `false` | Print one snapshot and exit |
| `--plain` | `false` | Do not clear the screen or read interactive keys |
| `--no-color` | `false` | Disable ANSI colors |
| `--version` | - | Print the version and exit |

SQL address examples:

```bash
# Connect directly to auto-discovered TiDB nodes, all using SQL port 4000
titop -m prometheus.example.com:9090 -u root -p 'password' -P 4000

# Connect through an F5 listener on port 6000 (backend TiDB may use port 4000)
titop -m prometheus.example.com:9090 -u root -p 'password' \
  --mysql-address f5.example.com:6000
```

Set `NO_COLOR=1` to disable colors as well.

## Interactive Keys

| Key | Action |
| --- | --- |
| `i` | All TiDB, TiKV, and PD nodes |
| `k` | TiKV thread-pool CPU |
| `s` | SQL types and active sessions |
| `l` | Schema Load performance view |
| `o` | Toggle Schema Overview/KV |
| `w` | TiKV request-time view |
| `e` | Collection errors and stale metrics |
| `p` | Pause/resume refresh |
| `Space` | Refresh immediately |
| `h` / `?` | Toggle help |
| `q` | Quit |

## Views and Metrics

### Cluster Activity

The first line shows cluster throughput, latency, connections, errors, component availability, and version. `QPS(1m)` is the execution rate of all SQL statements. `TPS(1m)` comes from `tidb_session_transaction_duration_seconds_count{scope="general"}` and represents the completion-event rate of general-scope transactions; it is not guaranteed to contain only successful commits and must not be treated as committed business volume. Both are Prometheus rates smoothed over the latest minute; they use a different window from the short-interval Schema Load QPS shown by its actual `INTERVAL`, so the values are not expected to match exactly. When all TiDB, TiKV, and PD node versions agree, `VERSION` shows the version in green; multiple versions produce a red `MIXED`; incomplete version metrics produce a default-color `N/A`. The second line contains SQL-backed diagnostics:

- `LONG QUERY`: non-Sleep rows in `CLUSTER_PROCESSLIST` whose elapsed time reaches the configured threshold.
- `LONG TXN`: rows in `CLUSTER_TIDB_TRX` whose transaction duration reaches the configured threshold.
- `CLUSTER TLS CFG`: inter-component TLS path configuration derived from `CLUSTER_CONFIG`. It is independent of TiTop's own `--mysql-tls` transport and does not validate files, certificate validity, or live connections.

TLS status values:

| Status | Color | Meaning |
| --- | --- | --- |
| `CONFIGURED` | Green | CA, certificate, and private-key paths are non-empty on every instance |
| `EMPTY` | Red | All relevant settings are empty |
| `INCONSISTENT` | Yellow | Configuration is incomplete or differs between components/instances |
| `UNKNOWN` | Yellow | The query succeeded but returned insufficient configuration data |
| `N/A` | Default | SQL credentials were not supplied, connection failed, or the query failed |

### Cluster Nodes

Nodes are ordered with DOWN instances first, then by descending CPU. QPS applies only to TiDB, so TiKV and PD nodes display `-`. `READ CMD/s` and `WRITE CMD/s` come from `tikv_storage_command_total` and count categorized TiKV storage commands; they are not key, SQL, transaction, or physical-disk I/O counts.

CPU is expressed relative to one core, so a multithreaded process can exceed 100%. RSS/HOST% depends on node_exporter host-memory metrics and displays `-` when no host can be matched.

### TiKV Thread-pool CPU

TiTop uses explicit TiDB Dashboard-style PromQL over `tikv_thread_cpu_seconds_total`. Unified Read, for example, uses:

```promql
sum(rate(tikv_thread_cpu_seconds_total{name=~"unified_read_po.*"}[1m])) by (instance)
```

Values represent aggregate CPU-core consumption by the pool, not host CPU utilization: `100%` is approximately one fully occupied core, while `400%` is approximately four cores.

### SQL Types

SQL type QPS comes from `tidb_executor_statement_total` and is grouped into four columns:

- DML / TXN
- DDL
- ADMIN
- OTHER

The SQL page omits the repeated TOP 5 TiKV Request panel to leave more space for SQL diagnostics.

### Active SQL Sessions

With SQL credentials configured, TiTop queries `CLUSTER_PROCESSLIST` and joins the current `CLUSTER_STATEMENTS_SUMMARY` window by instance and digest. `WIN EXEC` and `WIN AVG` are the cumulative execution count and weighted average latency for that digest in the current Statement Summary window. The window length is controlled by TiDB's `tidb_stmt_summary_refresh_interval`; these columns are not rolling ten-minute statistics. Up to 30 non-Sleep sessions are shown in descending elapsed-time order.

`DIGEST_ID` is a stable 13-character compact identifier derived again from the original TiDB digest. It provides an Oracle SQL ID-like operator experience, but is not compatible or interchangeable with Oracle SQL ID. Both the original TiDB digest and full SQL text are too long to display efficiently in a width-constrained terminal; `DIGEST_ID` provides a short, fixed-width value for quickly comparing active sessions without crowding out other important columns.

The same TiDB digest always produces the same `DIGEST_ID`. When two SQL texts look very similar, operators can first compare their `DIGEST_ID` values to determine whether they map to the same TiDB digest; different `DIGEST_ID` values guarantee different original digests. Because `DIGEST_ID` is shortened, a very small theoretical hash-collision risk remains. It is intended for fast terminal identification and correlation, not as a replacement for the original TiDB digest in audits or programmatic decisions. Compare the complete original digests whenever strict identity is required.

The connection ID is highlighted in red when session memory reaches 100 MiB or disk spill reaches 1 GiB. TiDB can occasionally expose an unsigned-underflow MEM/DISK value; TiTop treats values outside the valid signed range as zero instead of failing the entire page.

### Schema Load

With SQL credentials configured, press `l` to open the Schema Load view. TiTop reads cumulative counters from `CLUSTER_STATEMENTS_SUMMARY` across all TiDB instances and uses `CLUSTER_STATEMENTS_SUMMARY_HISTORY` to bridge summary refresh boundaries. It excludes `information_schema` so TiTop's own diagnostic SQL does not pollute the result. It aggregates by instance, schema, and summary window, calculates interval deltas between consecutive snapshots, and displays the top 20 schemas ordered by `TIME LOAD`. An empty schema remains displayed as `(none)`, meaning that no default schema was selected when the SQL statement ran.

Press `o` to switch between two subviews:

- `SCHEMA LOAD / OVERVIEW` shows overall QPS, write QPS, latency, time load, errors, keys, affected rows, and resource consumption, ordered by `TIME LOAD`.
- `SCHEMA LOAD / KV` shows `TOTAL KEYS/s`, `PROC KEYS/s`, `MVCC AMP`, `COP TASK/s`, `COP/EXEC`, `BACKOFF/s`, `WRITE KEYS/s`, `WRITE SIZE/s`, and `TXN RETRY/s`, ordered by `TOTAL KEYS/s`.

`MVCC AMP` is the interval ratio `TOTAL KEYS / PROC KEYS` and indicates MVCC read amplification. `COP/EXEC` is the average number of Coprocessor tasks generated per statement execution.

KV subview colors use these thresholds: `MVCC AMP` is yellow at `2x` and red at `10x`; `COP/EXEC` is yellow at `100` and red at `1000`; positive `BACKOFF/s` and `TXN RETRY/s` values are yellow and become red at `10/s` and `1/s`, respectively. Other throughput metrics are green by default. These thresholds are visual hints rather than an alerting policy.

- Every metric uses the latest successful sample period shown as `INTERVAL` in the title; no value accumulates for the lifetime of the TiTop process.
- `QPS` is the rate of all statements. `WRITE QPS` is the execution rate of `INSERT`, `UPDATE`, `DELETE`, and `REPLACE`, which is more reliable than an approximate TPS attributed by the default schema of `COMMIT` statements.
- `AVG LAT` is the interval-weighted average latency. `TIME LOAD` is total schema execution time divided by interval duration; `1.00s/s` is approximately one continuously consumed execution-time core.
- `ERR/s` and `ERR%` are the error rate per second and interval error percentage. `PROC KEYS/s`, `WRITE KEYS/s`, and `AFFECT ROWS/s` are interval deltas divided by sample duration.
- The first collection establishes a baseline, so load appears after the next refresh. Counter rollback, TiDB restart, or statement-summary reset never produces a negative delta and is reported as `RESET DETECTED`.
- `AVG MEM/EXEC` and `AVG DISK/EXEC` are execution-weighted average per-statement memory and temporary-disk usage, not throughput or current occupancy.

#### Schema QPS versus Cluster QPS

Cluster Activity `QPS(1m)` comes from the one-minute Prometheus rate of `tidb_executor_statement_total` and represents overall SQL throughput across the TiDB cluster. Schema Load `QPS` comes from the `EXEC_COUNT` difference between consecutive `CLUSTER_STATEMENTS_SUMMARY` snapshots divided by the actual title `INTERVAL`. The data sources, windows, and accounting semantics differ, so the sum of Schema QPS values is not expected to equal Cluster QPS.

> [!IMPORTANT]
> **Schema QPS is only a reference for relative schema activity and workload trends; it is not an exact or complete per-schema request count.** `SCHEMA_NAME` is the default schema selected on the connection when a statement executes, which might not be the schema containing the objects actually accessed. Cross-schema SQL cannot be apportioned by its real access share either.

Schema QPS can also be affected by:

- A short actual sample interval of several seconds, versus the one-minute smoothing window used by Cluster QPS.
- Statement digest eviction caused by Statement Summary capacity limits.
- TiDB restarts, summary clearing, window transitions, or collection failures that leave an interval incomplete.
- Settings such as `tidb_stmt_summary_internal_query`, which control which statements enter Statement Summary.
- Statements without a selected default schema being attributed to `(none)`, even when fully qualified object names access a business schema.

Use Cluster QPS to assess total cluster throughput and Schema QPS to compare which default schemas are relatively more active at the moment. Do not use Schema QPS as the sole basis for capacity planning, billing, auditing, or any requirement for exact request counts.

`TIME LOAD` is calculated as:

```text
TIME LOAD = total SQL execution time in the interval / actual sample duration
```

For example, if a schema accumulates 50 seconds of SQL execution time during a 10-second sample, its `TIME LOAD` is `5.00s/s`, representing approximately five concurrent database-time units during that interval. It includes CPU execution and waits for locks, TiKV RPC, Coprocessor, network, disk, and transaction commit, so it is not CPU utilization.

| Observation | Suggested interpretation |
| --- | --- |
| High `TIME LOAD`, high QPS, normal `AVG LAT` | Usually a high-throughput workload and not necessarily abnormal |
| High `TIME LOAD` and high `AVG LAT` | Investigate slow SQL, lock waits, or downstream latency |
| High `TIME LOAD` and high `ERR%` | Investigate SQL execution errors |
| High `TIME LOAD` and high `MVCC AMP` | Investigate MVCC historical-version read amplification |
| High `TIME LOAD` and high `COP/EXEC` | A statement might scan many Regions per execution |
| High `TIME LOAD` and high `BACKOFF/s` | Investigate lock conflicts, Region events, or RPC retries |
| High `WRITE QPS` and `WRITE SIZE/s` | The schema currently has a high write workload |

`TIME LOAD` is therefore a useful default ordering and investigation entry point for Top Schema, but it does not prove that a schema has a performance problem by itself. Interpret it together with the Overview and KV subviews.

Statement digests can be evicted because of `tidb_stmt_summary_max_stmt_count`, so this view is intended for real-time performance observation rather than audit-grade accounting.

## Colors and Thresholds

- P99 latency: yellow at 200 ms, red at 1 second.
- Node CPU: yellow at 70%, red at 90%.
- QPS/TPS: yellow at the configured high-load threshold; red when high throughput coincides with P99 ≥ 1 second, execution errors, or any TiDB CPU ≥ 90%.
- Long queries/transactions: red when the current count is greater than zero.
- Node status: UP is green, DOWN is red, and unknown is yellow.
- Active-session connection ID: red when memory or disk-spill thresholds are reached.

These colors are visual hints, not a replacement for a production alerting policy such as Prometheus Alertmanager.

## Build and Test

The command is separated by responsibility: `main.go` only starts the program, `config.go` owns CLI configuration, `app.go` manages the refresh lifecycle, `render_text.go` and `render_format.go` implement terminal output, `output_json.go` owns the JSON contract, and `sql_collector.go` coordinates SQL diagnostics. Prometheus, TiDB SQL, and terminal capabilities remain in dedicated `internal` packages.

```bash
make test
make vet
make build
```

The native binary is written to `bin/titop`. GitHub Actions runs formatting, tests, coverage, and `go vet` on Go 1.23 and the current stable release, plus the race detector, Staticcheck, govulncheck, and cross-platform build checks.

Build Linux, macOS, and Windows releases:

```bash
make release
```

Outputs:

```text
release/titop-linux-arm64
release/titop-linux-amd64
release/titop-darwin-arm64
release/titop-darwin-amd64
release/titop-windows-amd64.exe
release/checksums.txt
```

Override the embedded version:

```bash
make release VERSION=0.9.0
```

## One-shot and Scripted Output

```bash
./titop -m 10.0.0.10:9090 --once --no-color
./titop -m 10.0.0.10:9090 --plain --no-color
```

`--once` exits non-zero when Prometheus or SQL-enhanced queries fail. Use `--output json` for scripts, inspections, and CI. The top-level `schema_version` identifies the output contract; `snapshot.Availability` distinguishes real zero values from metrics with no data, while `snapshot.Stale` identifies cached values and their collection times.

Pushing a `v*` Git tag triggers a GoReleaser workflow that creates multi-platform archives, SHA-256 checksums, and a GitHub Release. The default local version comes from `git describe` and can be overridden with `make release VERSION=...`.

## Known Limitations

- Prometheus Basic Auth, Bearer Token, client certificates, and custom CAs are not supported yet.
- Individual metrics or system tables can differ between TiDB/TiKV versions.
- The display cluster name remains separate from filtering; explicitly use `--cluster-label` with shared Prometheus instances.

## Troubleshooting

### Invalid Prometheus URL

Verify the host and port. `IP:port` is automatically prefixed with `http://`; HTTPS must be explicitly specified.

### SQL view reports a connection error

Verify that Prometheus returns an UP TiDB instance (or use `--mysql-address`), the address is reachable, credentials and `PROCESS`/diagnostic privileges are correct, and required SQL TLS options are configured.

### Metrics are zero or WARN is displayed

Press `e` to inspect errors and last-successful sample times. TiTop retains the most recent successful value for a failed metric and marks it stale.

### Colors or layout look wrong

Use `--no-color` to rule out ANSI rendering issues and increase terminal width. For redirected output, use `--plain --no-color`.

## Project Layout

```text
cmd/titop/             CLI, event loop, and terminal rendering
internal/monitor/      PromQL definitions, concurrent collection, and snapshot aggregation
internal/prometheus/   Prometheus HTTP API client
internal/tidbsql/      TiDB SQL connection and diagnostic queries
internal/terminal/     TTY raw mode and terminal width
```

## Differences from oratop

Oracle ASH and wait events do not map directly to TiDB Prometheus metrics. TiTop uses accumulated TiKV request time as an approximation of wait pressure and, when SQL credentials are supplied, uses TiDB cluster system tables for active SQL and transaction state.

## Roadmap

- Prometheus Basic Auth, Bearer Token, mTLS, and custom CA support.
- TiKV hotspot, Region, Raft, disk, and PD scheduling views.
- Interactive sorting/filtering and configurable session-resource thresholds.

## License

TiTop is licensed under the [Apache License 2.0](LICENSE). See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for dependency license information.
