package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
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

func run() {
	cfg, showVersion, err := loadConfig()
	if err != nil {
		fatal(err.Error())
	}
	if showVersion {
		fmt.Println("titop", version)
		return
	}
	var promClient *prometheus.Client
	if cfg.endpoint != "" {
		promClient, err = prometheus.New(cfg.endpoint, cfg.timeout)
		if err != nil {
			fatal(err.Error())
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var sqlClient *tidbsql.Client
	var schemaTracker *tidbsql.SchemaTracker
	if cfg.sqlEnabled {
		addresses, err := parseSQLAddresses(cfg.mysqlAddress)
		if err != nil {
			fatal(err.Error())
		}
		sqlClient, err = tidbsql.New(cfg.mysqlUser, cfg.mysqlPassword, cfg.timeout, tidbsql.Options{
			Addresses: addresses, Port: cfg.mysqlPort, TLS: cfg.mysqlTLS, TLSCA: cfg.mysqlTLSCA, TLSServerName: cfg.mysqlTLSServerName,
		})
		if err != nil {
			fatal(err.Error())
		}
		schemaTracker = tidbsql.NewSchemaTracker()
		defer sqlClient.Close()
	}
	if cfg.ash {
		if err := runASH(ctx, cfg, sqlClient, promClient); err != nil {
			fatal(err.Error())
		}
		return
	}
	keys := make(chan byte, 1)
	if !cfg.once && !cfg.plain {
		if info, e := os.Stdin.Stat(); e == nil && info.Mode()&os.ModeCharDevice != 0 {
			if state, e := terminal.MakeRaw(os.Stdin); e == nil {
				defer state.Restore()
				go readKeys(keys)
			}
		}
	}
	current, previous, paused, schemaKV := instances, instances, false, false
	color := !cfg.noColor && !cfg.once && !cfg.plain && os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb" && isTerminal(os.Stdout)
	promCollector := monitor.NewCollector(promClient)
	sqlCollector := newSQLCollector(sqlClient, schemaTracker)
	snap := collect(ctx, promCollector, cfg.timeout, cfg.clusterName, cfg.clusterLabel, current, cfg.output == "json")
	sqlSnap := sqlCollector.collect(ctx, snap.Instances, cfg.timeout, cfg.longQueryThreshold, cfg.longTxnThreshold, current == schemaLoads || cfg.output == "json")
	for {
		if cfg.output == "json" {
			if err := writeJSONSnapshot(os.Stdout, cfg.endpoint, snap, sqlSnap); err != nil {
				fatal("encode JSON: " + err.Error())
			}
		} else {
			draw(cfg.endpoint, snap, sqlSnap, sqlClient, current, schemaKV, paused, cfg.interval, cfg.longQueryThreshold, cfg.longTxnThreshold, cfg.highQPS, cfg.highTPS, cfg.plain || cfg.once, color)
		}
		if cfg.once {
			if len(snap.Errors) > 0 || sqlSnap.hasErrors() {
				os.Exit(1)
			}
			return
		}
		timer := time.NewTimer(cfg.interval)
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
			snap = collect(ctx, promCollector, cfg.timeout, cfg.clusterName, cfg.clusterLabel, current, false)
			sqlSnap = sqlCollector.collect(ctx, snap.Instances, cfg.timeout, cfg.longQueryThreshold, cfg.longTxnThreshold, current == schemaLoads)
		}
	}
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

func fatal(message string) { fmt.Fprintln(os.Stderr, "titop:", message); os.Exit(2) }
