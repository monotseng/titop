package tidbsql

import (
	"context"
	"crypto/tls"
	"database/sql/driver"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"

	"titop/internal/monitor"
)

func mockClient(t *testing.T) (*Client, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return &Client{db: db}, mock
}

func TestActiveSessionsScansRows(t *testing.T) {
	client, mock := mockClient(t)
	columns := []string{"INSTANCE", "ID", "USER", "HOST", "DB", "COMMAND", "TIME", "STATE", "INFO", "DIGEST", "MEM", "DISK", "EXEC_COUNT", "AVG_LATENCY"}
	mock.ExpectQuery("(?s)FROM information_schema.CLUSTER_PROCESSLIST").WillReturnRows(
		sqlmock.NewRows(columns).AddRow("tidb-1:4000", 7, "app", "host", "shop", "Query", 12, "running", "select 1", "abc", "1024", "2048", 3, 1500000),
	)
	rows, err := client.ActiveSessions(context.Background())
	if err != nil || len(rows) != 1 {
		t.Fatalf("ActiveSessions() rows=%#v err=%v", rows, err)
	}
	if rows[0].ID != 7 || rows[0].Memory != 1024 || rows[0].AverageLatency != 1500*time.Microsecond {
		t.Fatalf("unexpected session: %#v", rows[0])
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestSchemaSummaryScansRows(t *testing.T) {
	client, mock := mockClient(t)
	columns := []string{"INSTANCE", "SCHEMA", "BEGIN", "EXEC", "WRITE", "ERRORS", "LATENCY", "TOTAL_KEYS", "PROCESSED_KEYS", "COP", "BACKOFF", "WRITE_KEYS", "WRITE_SIZE", "RETRIES", "ROWS", "MEM", "DISK"}
	values := []driver.Value{"tidb-1:4000", "shop", time.Now(), 10, 4, 1, 2000, 100, 80, 5, 2, 30, 4096, 1, 4, 8192, 0}
	mock.ExpectQuery("(?s)FROM information_schema.CLUSTER_STATEMENTS_SUMMARY").WithArgs(sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows(columns).AddRow(values...))
	rows, err := client.SchemaSummary(context.Background(), time.Now().Add(-time.Second))
	if err != nil || len(rows) != 1 {
		t.Fatalf("SchemaSummary() rows=%#v err=%v", rows, err)
	}
	if rows[0].Schema != "shop" || rows[0].Counters.Executions != 10 || rows[0].Counters.WriteSize != 4096 {
		t.Fatalf("unexpected schema sample: %#v", rows[0])
	}
}

func TestDiagnosticQueries(t *testing.T) {
	client, mock := mockClient(t)
	mock.ExpectQuery("(?s)FROM information_schema.CLUSTER_TIDB_TRX").WithArgs(int64(60)).WillReturnRows(sqlmock.NewRows([]string{"COUNT"}).AddRow(2))
	count, err := client.LongTransactionCount(context.Background(), time.Minute)
	if err != nil || count != 2 {
		t.Fatalf("LongTransactionCount()=%d, %v", count, err)
	}
	mock.ExpectQuery("(?s)FROM information_schema.CLUSTER_CONFIG").WillReturnRows(sqlmock.NewRows([]string{"TYPE", "INSTANCE", "KEY", "VALUE"}).
		AddRow("tidb", "tidb-1", "ca", "x").AddRow("tidb", "tidb-1", "cert", "x").AddRow("tidb", "tidb-1", "key", "x").
		AddRow("tikv", "tikv-1", "ca", "x").AddRow("tikv", "tikv-1", "cert", "x").AddRow("tikv", "tikv-1", "key", "x").
		AddRow("pd", "pd-1", "ca", "x").AddRow("pd", "pd-1", "cert", "x").AddRow("pd", "pd-1", "key", "x"))
	status, err := client.ClusterTLSStatus(context.Background())
	if err != nil || status != "CONFIGURED" {
		t.Fatalf("ClusterTLSStatus()=%q, %v", status, err)
	}
}

func TestConnectRequiresDiscoveredEndpoint(t *testing.T) {
	client, err := New("monitor", "secret", time.Second, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Connect(context.Background(), nil); err == nil || !strings.Contains(err.Error(), "UP TiDB") {
		t.Fatalf("unexpected Connect error: %v", err)
	}
}

func TestClientTLSOptions(t *testing.T) {
	client, err := New("monitor", "secret", time.Second, Options{Port: 4400, TLS: true, TLSServerName: "tidb.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if client.tlsConfig == nil || client.tlsConfig.MinVersion != tls.VersionTLS12 || client.tlsConfig.ServerName != "tidb.example.com" {
		t.Fatalf("unexpected TLS config: %#v", client.tlsConfig)
	}
	if client.port != "4400" {
		t.Fatalf("client port = %q, want 4400", client.port)
	}
}

func TestActiveSessionsUsesCurrentSummaryWindow(t *testing.T) {
	if strings.Contains(strings.ToUpper(activeSessionsQuery), "INTERVAL 10 MINUTE") {
		t.Fatal("active-session summary must not claim a rolling ten-minute window")
	}
	if !strings.Contains(activeSessionsQuery, "CLUSTER_STATEMENTS_SUMMARY") {
		t.Fatal("active-session query must join the current statement-summary window")
	}
	if !strings.Contains(activeSessionsQuery, `NOT LIKE '/* titop */%'`) {
		t.Fatal("active-session query must exclude TiTop's concurrent diagnostic queries")
	}
}

func TestSQLAddresses(t *testing.T) {
	instances := []monitor.Instance{
		{Name: "10.0.0.2:10080", Role: "TIDB", Status: "UP"},
		{Name: "[2001:db8::1]:10080", Role: "TIDB", Status: "UP"},
		{Name: "10.0.0.1:10080", Role: "TIDB", Status: "DOWN"},
		{Name: "10.0.0.3:20180", Role: "TIKV", Status: "UP"},
	}
	want := []string{"10.0.0.2:4000", "[2001:db8::1]:4000"}
	if got := sqlAddresses(instances, "4000"); !reflect.DeepEqual(got, want) {
		t.Fatalf("sqlAddresses() = %#v, want %#v", got, want)
	}
	wantCustom := []string{"10.0.0.2:4400", "[2001:db8::1]:4400"}
	if got := sqlAddresses(instances, "4400"); !reflect.DeepEqual(got, wantCustom) {
		t.Fatalf("sqlAddresses(custom port) = %#v, want %#v", got, wantCustom)
	}
}

func TestResourceBytes(t *testing.T) {
	tests := []struct {
		value string
		want  int64
	}{
		{"104857600", 104857600},
		{"0", 0},
		{"18446744073709098156", 0},
		{"invalid", 0},
	}
	for _, tt := range tests {
		if got := resourceBytes([]byte(tt.value)); got != tt.want {
			t.Errorf("resourceBytes(%q) = %d, want %d", tt.value, got, tt.want)
		}
	}
}

func TestClusterTLSStatus(t *testing.T) {
	configs := func(value string) []tlsConfig {
		return []tlsConfig{
			{component: "tidb", instance: "tidb-1", key: "ca", value: value},
			{component: "tidb", instance: "tidb-1", key: "cert", value: value},
			{component: "tidb", instance: "tidb-1", key: "key", value: value},
			{component: "tikv", instance: "tikv-1", key: "ca", value: value},
			{component: "tikv", instance: "tikv-1", key: "cert", value: value},
			{component: "tikv", instance: "tikv-1", key: "key", value: value},
			{component: "pd", instance: "pd-1", key: "ca", value: value},
			{component: "pd", instance: "pd-1", key: "cert", value: value},
			{component: "pd", instance: "pd-1", key: "key", value: value},
		}
	}
	if got := clusterTLSStatus(configs("/tls/file.pem")); got != "CONFIGURED" {
		t.Fatalf("configured TLS status = %q, want CONFIGURED", got)
	}
	if got := clusterTLSStatus(configs("")); got != "EMPTY" {
		t.Fatalf("empty TLS status = %q, want EMPTY", got)
	}
	mixed := configs("/tls/file.pem")
	mixed[4].value = ""
	if got := clusterTLSStatus(mixed); got != "INCONSISTENT" {
		t.Fatalf("mixed TLS status = %q, want INCONSISTENT", got)
	}
	if got := clusterTLSStatus(nil); got != "UNKNOWN" {
		t.Fatalf("missing TLS status = %q, want UNKNOWN", got)
	}
}

func TestASHSessions(t *testing.T) {
	client, mock := mockClient(t)
	for _, include := range []bool{true, false} {
		info, sql := "''", ""
		if include {
			info = "COALESCE[(]p.INFO, ''[)]"
			sql = "SELECT 1"
		}
		mock.ExpectQuery("(?s)COALESCE[(]p.STATE, ''[)], " + info + ", .*FROM information_schema.CLUSTER_PROCESSLIST AS p WHERE p.COMMAND <> 'Sleep'").WillReturnRows(
			sqlmock.NewRows(strings.Fields("instance id user host db command time state sql digest mem disk count latency")).AddRow("node", 1, "app", "host", "db", "Query", 2, "running", sql, "abc", "1024", "0", 0, 0))
		rows, err := client.ASHSessions(context.Background(), include)
		if err != nil || len(rows) != 1 || rows[0].SQL != sql || rows[0].Memory != 1024 {
			t.Fatal(err, rows)
		}
	}
}
