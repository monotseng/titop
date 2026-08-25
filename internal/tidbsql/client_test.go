package tidbsql

import (
	"crypto/tls"
	"reflect"
	"strings"
	"testing"
	"time"

	"titop/internal/monitor"
)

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
