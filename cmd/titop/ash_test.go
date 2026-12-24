package main

import (
	"context"
	"encoding/csv"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"titop/internal/tidbsql"
)

func TestASHWindow(t *testing.T) {
	now := time.Date(2026, 12, 16, 2, 0, 0, 0, time.Local)
	for _, tt := range []struct{ spec, start, end string }{
		{"01:00-05:00", "16 01:00", "16 05:00"},
		{"23:00-06:00", "15 23:00", "16 06:00"},
		{"23:00-02:00", "16 23:00", "17 02:00"},
		{"00:00-02:00", "17 00:00", "17 02:00"},
		{"2026-12-17 12:00:00,2026-12-17 13:00:00", "17 12:00", "17 13:00"},
		{"", "16 02:00", "17 00:00"},
	} {
		a, b, e := ashWindow(now, tt.spec, false)
		if e != nil || a.Format("02 15:04") != tt.start || b.Format("02 15:04") != tt.end {
			t.Errorf("%s: %v %v %v", tt.spec, a, b, e)
		}
	}
	for _, v := range []string{"11:00-11:00", "24:00-05:00", "bad", "2026-12-15 00:00:00,2026-12-15 01:00:00"} {
		if _, _, e := ashWindow(now, v, false); e == nil {
			t.Error(v)
		}
	}
}

func readASH(t *testing.T, path string) [][]string {
	t.Helper()
	data, e := os.ReadFile(path)
	if e != nil || !strings.HasPrefix(string(data), "\ufeff") {
		t.Fatalf("missing BOM: %v", e)
	}
	rows, e := csv.NewReader(strings.NewReader(string(data[3:]))).ReadAll()
	if e != nil {
		t.Fatal(e)
	}
	return rows
}

func TestASHCSV(t *testing.T) {
	at := time.Date(2026, 12, 16, 2, 0, 0, 0, time.Local)
	for _, off := range []bool{true, false} {
		cfg := config{ashDir: t.TempDir(), ashNoSQL: off}
		out, e := openASH(cfg, at)
		if e != nil {
			t.Fatal(e)
		}
		row := tidbsql.Session{Digest: strings.Repeat("a", 64), Memory: 1 << 20, User: "=1+1", Database: "订单"}
		for _, sql := range []string{"", "SELECT \"a,b\"\nFROM\tt", "SELECT 2"} {
			row.SQL = sql
			if e := out.write(at, []tidbsql.Session{row}); e != nil {
				t.Fatal(e)
			}
		}
		if e := out.close(); e != nil {
			t.Fatal(e)
		}
		if _, e := openASH(cfg, at); !os.IsExist(e) {
			t.Fatalf("collision: %v", e)
		}
		a := readASH(t, filepath.Join(cfg.ashDir, "ash_20261216_020000.csv"))
		if len(a) != 4 || len(a[0]) != 12 || a[1][9] != row.Digest || a[1][10] != "1.000000" || a[1][3] != "'=1+1" || strings.Contains(strings.Join(a[2], ","), "SELECT") {
			t.Fatal(a)
		}
		path := filepath.Join(cfg.ashDir, "sql_20261216_020000.csv")
		if off {
			if _, e := os.Stat(path); !os.IsNotExist(e) {
				t.Fatal(e)
			}
			continue
		}
		d := readASH(t, path)
		if len(d) != 2 || d[1][2] != "订单" || d[1][3] != "SELECT \"a,b\" FROM t" {
			t.Fatal(d)
		}
	}
}

func TestASHRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := config{ashDir: t.TempDir(), ashInterval: time.Millisecond, timeout: time.Second}
	calls := 0
	err := recordASH(ctx, cfg, time.Now().Add(time.Second), func(context.Context) ([]tidbsql.Session, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("temporary")
		}
		cancel()
		return []tidbsql.Session{{Digest: "abc"}}, nil
	})
	paths, _ := filepath.Glob(filepath.Join(cfg.ashDir, "ash_*.csv"))
	if err != nil || calls != 2 || len(paths) != 1 || len(readASH(t, paths[0])) != 2 {
		t.Fatal(err, calls)
	}
}
