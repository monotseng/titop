package main

import (
	"strings"
	"testing"
	"time"
)

func validConfig() config {
	return config{
		output: "text", mysqlPort: 4000,
		interval: 5 * time.Second, timeout: 4 * time.Second,
		longQueryThreshold: 10 * time.Second, longTxnThreshold: time.Minute,
		highQPS: 50000, highTPS: 5000,
	}
}

func TestConfigValidation(t *testing.T) {
	tests := []struct {
		name, want string
		mutate     func(*config)
	}{
		{"interval", "interval", func(c *config) { c.interval = 500 * time.Millisecond }},
		{"timeout", "timeout", func(c *config) { c.timeout = 0 }},
		{"threshold", "threshold", func(c *config) { c.longTxnThreshold = 0 }},
		{"load", "high-qps", func(c *config) { c.highQPS = 0 }},
		{"output", "output", func(c *config) { c.output = "yaml" }},
		{"port", "port", func(c *config) { c.mysqlPort = 70000 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.mutate(&cfg)
			if err := cfg.validate(); err == nil || !strings.Contains(strings.ToLower(err.Error()), tt.want) {
				t.Fatalf("validate() error = %v, want %q", err, tt.want)
			}
		})
	}
}

func TestJSONConfigForcesOneShotPlainOutput(t *testing.T) {
	cfg := validConfig()
	cfg.output = "json"
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	if !cfg.once || !cfg.plain || !cfg.noColor {
		t.Fatalf("JSON config was not normalized: %#v", cfg)
	}
}
