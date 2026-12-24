package main

import (
	"context"
	"fmt"
	"log"
	"strings"
	"time"

	"titop/internal/monitor"
	"titop/internal/prometheus"
	"titop/internal/tidbsql"
)

// ashWindow returns the active or next half-open interval in local time.
func ashWindow(now time.Time, spec string, repeat bool) (time.Time, time.Time, error) {
	var zero time.Time
	if strings.Contains(spec, ",") {
		a, b, _ := strings.Cut(spec, ",")
		start, e1 := time.ParseInLocation(time.DateTime, strings.TrimSpace(a), now.Location())
		end, e2 := time.ParseInLocation(time.DateTime, strings.TrimSpace(b), now.Location())
		if repeat || e1 != nil || e2 != nil || !start.Before(end) || !now.Before(end) {
			return zero, zero, fmt.Errorf("invalid or expired dated --ash-window (single run only)")
		}
		return start, end, nil
	}
	if spec == "" && !repeat {
		return now, time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, now.Location()), nil
	}
	a, b, _ := strings.Cut(spec, "-")
	parse := func(v string) (time.Time, error) {
		return time.ParseInLocation("2006-01-02 15:04", now.Format(time.DateOnly)+" "+v, now.Location())
	}
	start, e1 := parse(a)
	end, e2 := parse(b)
	if e1 != nil || e2 != nil || start.Equal(end) {
		return zero, zero, fmt.Errorf("expected --ash-window HH:MM-HH:MM with distinct times")
	}
	if end.Before(start) {
		if now.Before(end) {
			start = start.AddDate(0, 0, -1)
		} else {
			end = end.AddDate(0, 0, 1)
		}
	} else if !now.Before(end) {
		start = start.AddDate(0, 0, 1)
		end = end.AddDate(0, 0, 1)
	}
	return start, end, nil
}

type ashSampler func(context.Context) ([]tidbsql.Session, error)

func runASH(ctx context.Context, cfg config, client *tidbsql.Client, prom *prometheus.Client) error {
	sample := func(ctx context.Context) ([]tidbsql.Session, error) {
		var nodes []monitor.Instance
		if cfg.mysqlAddress == "" && client.Address() == "" {
			nodes = monitor.NewCollector(prom).Collect(ctx, monitor.CollectOptions{ClusterLabel: cfg.clusterLabel}).Instances
		}
		if err := client.Connect(ctx, nodes); err != nil {
			return nil, err
		}
		return client.ASHSessions(ctx, !cfg.ashNoSQL)
	}
	for ctx.Err() == nil {
		start, end, err := ashWindow(time.Now(), cfg.ashWindow, cfg.ashRepeat)
		if err != nil {
			return err
		}
		log.Printf("ASH window %s to %s", start, end)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Until(start)):
		}
		if !time.Now().Before(end) {
			return fmt.Errorf("missed ASH window ending %s", end)
		}
		if err := recordASH(ctx, cfg, end, sample); err != nil {
			return err
		}
		if !cfg.ashRepeat && cfg.ashWindow != "" {
			return nil
		}
	}
	return nil
}

func recordASH(ctx context.Context, cfg config, end time.Time, sample ashSampler) (err error) {
	out, err := openASH(cfg, time.Now())
	if err != nil {
		return err
	}
	defer func() {
		if e := out.close(); err == nil {
			err = e
		}
	}()
	window, cancel := context.WithDeadline(ctx, end)
	defer cancel()
	ticker := time.NewTicker(cfg.ashInterval)
	defer ticker.Stop()
	var good, failed int
	defer func() { log.Printf("ASH completed: %d successful samples, %d failed", good, failed) }()
	for window.Err() == nil && time.Now().Before(end) {
		at := time.Now()
		query, stop := context.WithTimeout(window, cfg.timeout)
		rows, e := sample(query)
		stop()
		if e != nil {
			if window.Err() != nil {
				break
			}
			failed++
			log.Printf("ASH sample %s failed: %v", at.Format(time.DateTime), e)
		} else {
			if err := out.write(at, rows); err != nil {
				return err
			}
			good++
		}
		select {
		case <-window.Done():
		case <-ticker.C:
		}
	}
	if good == 0 && ctx.Err() == nil && !cfg.ashRepeat && cfg.ashWindow != "" {
		return fmt.Errorf("no successful ASH samples")
	}
	return nil
}
