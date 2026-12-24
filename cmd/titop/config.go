package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

type config struct {
	ash, ashNoSQL, ashRepeat                                    bool
	ashWindow, ashDir                                           string
	ashInterval                                                 time.Duration
	prometheusSpec, endpoint, clusterName, clusterLabel, output string
	mysqlUser, mysqlPassword, mysqlAddress, mysqlTLSCA          string
	mysqlTLSServerName                                          string
	mysqlPort                                                   int
	highQPS, highTPS                                            float64
	interval, timeout, longQueryThreshold, longTxnThreshold     time.Duration
	once, plain, noColor, mysqlTLS, sqlEnabled                  bool
}

func loadConfig() (config, bool, error) {
	var cfg config
	var showVersion bool
	flag.StringVar(&cfg.prometheusSpec, "prometheus", env("TITOP_PROMETHEUS", ""), "[cluster@]Prometheus address (for example: 127.0.0.1:9090)")
	flag.StringVar(&cfg.prometheusSpec, "m", env("TITOP_PROMETHEUS", ""), "shorthand for --prometheus")
	flag.StringVar(&cfg.mysqlUser, "u", env("TITOP_MYSQL_USER", ""), "TiDB SQL user (enables active-session SQL view with -p)")
	flag.StringVar(&cfg.mysqlUser, "user", env("TITOP_MYSQL_USER", ""), "same as -u")
	flag.StringVar(&cfg.mysqlPassword, "p", env("TITOP_MYSQL_PASSWORD", ""), "TiDB SQL password (enables active-session SQL view with -u)")
	flag.StringVar(&cfg.mysqlPassword, "password", env("TITOP_MYSQL_PASSWORD", ""), "same as -p")
	flag.IntVar(&cfg.mysqlPort, "P", envInt("TITOP_MYSQL_PORT", 4000), "SQL port for auto-discovered TiDB hosts only; do not use with --mysql-address")
	flag.IntVar(&cfg.mysqlPort, "port", envInt("TITOP_MYSQL_PORT", 4000), "same as -P (auto-discovered TiDB hosts only)")
	flag.StringVar(&cfg.mysqlAddress, "mysql-address", env("TITOP_MYSQL_ADDRESS", ""), "explicit SQL host:port, e.g. F5/VIP f5.example.com:6000; do not use with -P/--port")
	flag.BoolVar(&cfg.mysqlTLS, "mysql-tls", false, "encrypt the TiDB SQL connection with TLS")
	flag.StringVar(&cfg.mysqlTLSCA, "mysql-tls-ca", env("TITOP_MYSQL_TLS_CA", ""), "CA PEM file for the TiDB SQL TLS connection")
	flag.StringVar(&cfg.mysqlTLSServerName, "mysql-tls-server-name", env("TITOP_MYSQL_TLS_SERVER_NAME", ""), "server name verified by the TiDB SQL TLS connection")
	flag.StringVar(&cfg.clusterLabel, "cluster-label", env("TITOP_CLUSTER_LABEL", ""), "match the Prometheus tidb_cluster label")
	flag.StringVar(&cfg.output, "output", "text", "output format: text or json")
	flag.DurationVar(&cfg.interval, "interval", 5*time.Second, "refresh interval")
	flag.DurationVar(&cfg.timeout, "timeout", 4*time.Second, "query timeout")
	flag.DurationVar(&cfg.longQueryThreshold, "long-query-threshold", 10*time.Second, "running-query duration considered long")
	flag.DurationVar(&cfg.longTxnThreshold, "long-txn-threshold", time.Minute, "transaction duration considered long")
	flag.Float64Var(&cfg.highQPS, "high-qps", 50000, "QPS threshold for high load")
	flag.Float64Var(&cfg.highTPS, "high-tps", 5000, "TPS threshold for high load")
	flag.BoolVar(&cfg.once, "once", false, "print one snapshot and exit")
	flag.BoolVar(&cfg.plain, "plain", false, "do not clear the terminal or read keys")
	flag.BoolVar(&cfg.noColor, "no-color", false, "disable ANSI colors")
	flag.BoolVar(&showVersion, "version", false, "print version")
	flag.BoolVar(&cfg.ash, "ash", false, "record active sessions to CSV without the interactive display")
	flag.StringVar(&cfg.ashWindow, "ash-window", "", "local HH:MM-HH:MM or YYYY-MM-DD HH:MM:SS,YYYY-MM-DD HH:MM:SS (default continuous)")
	flag.DurationVar(&cfg.ashInterval, "ash-interval", 5*time.Second, "ASH sampling interval (minimum 1s)")
	flag.StringVar(&cfg.ashDir, "ash-dir", "./ash", "ASH output directory")
	flag.BoolVar(&cfg.ashNoSQL, "ash-no-sql", false, "omit the SQL sample dictionary")
	flag.BoolVar(&cfg.ashRepeat, "ash-repeat", false, "repeat the HH:MM-HH:MM window daily")
	flag.Parse()
	if showVersion {
		return cfg, true, nil
	}
	if err := cfg.validate(); err != nil {
		return config{}, false, err
	}
	if cfg.ash && cfg.mysqlAddress != "" {
		return cfg, false, nil
	}
	cluster, endpoint, err := parsePrometheusSpec(cfg.prometheusSpec)
	if err != nil {
		return config{}, false, err
	}
	cfg.clusterName, cfg.endpoint = cluster, endpoint
	return cfg, false, nil
}

func (cfg *config) validate() error {
	if cfg.interval < time.Second {
		return fmt.Errorf("interval must be at least 1s")
	}
	if cfg.timeout <= 0 {
		return fmt.Errorf("timeout must be greater than zero")
	}
	if cfg.longQueryThreshold < time.Second || cfg.longTxnThreshold < time.Second {
		return fmt.Errorf("long-query-threshold and long-txn-threshold must be at least 1s")
	}
	if cfg.highQPS <= 0 || cfg.highTPS <= 0 {
		return fmt.Errorf("high-qps and high-tps must be greater than zero")
	}
	if cfg.output != "text" && cfg.output != "json" {
		return fmt.Errorf("output must be text or json")
	}
	if cfg.mysqlPort < 1 || cfg.mysqlPort > 65535 {
		return fmt.Errorf("MySQL port must be between 1 and 65535")
	}
	if cfg.output == "json" {
		cfg.once, cfg.plain, cfg.noColor = true, true, true
	}
	userSet := flagWasSet("u") || flagWasSet("user") || os.Getenv("TITOP_MYSQL_USER") != ""
	passwordSet := flagWasSet("p") || flagWasSet("password") || os.Getenv("TITOP_MYSQL_PASSWORD") != ""
	if userSet != passwordSet {
		return fmt.Errorf("-u/--user and -p/--password must be provided together to enable SQL diagnostics")
	}
	portSet := flagWasSet("P") || flagWasSet("port") || os.Getenv("TITOP_MYSQL_PORT") != ""
	if !userSet && (cfg.mysqlAddress != "" || portSet || cfg.mysqlTLS || cfg.mysqlTLSCA != "" || cfg.mysqlTLSServerName != "") {
		return fmt.Errorf("MySQL connection options require -u/--user and -p/--password")
	}
	if cfg.mysqlAddress != "" && portSet {
		return fmt.Errorf("-P/--port cannot be combined with --mysql-address because explicit addresses already include ports")
	}
	cfg.sqlEnabled = userSet
	if cfg.ash {
		if !userSet || cfg.mysqlUser == "" {
			return fmt.Errorf("--ash requires SQL credentials (-u and -p)")
		}
		if cfg.once {
			return fmt.Errorf("--ash conflicts with --once and --output json")
		}
		if cfg.ashInterval < time.Second || strings.TrimSpace(cfg.ashDir) == "" {
			return fmt.Errorf("--ash requires --ash-interval >= 1s and a nonempty --ash-dir")
		}
		cfg.mysqlAddress = strings.TrimSpace(cfg.mysqlAddress)
	} else {
		var invalid string
		flag.Visit(func(f *flag.Flag) {
			if strings.HasPrefix(f.Name, "ash-") {
				invalid = f.Name
			}
		})
		if invalid != "" {
			return fmt.Errorf("--%s requires --ash", invalid)
		}
	}
	return nil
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
	if value := os.Getenv(key); value != "" {
		return value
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
