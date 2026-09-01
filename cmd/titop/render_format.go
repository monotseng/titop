package main

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mattn/go-runewidth"

	"titop/internal/monitor"
	"titop/internal/terminal"
)

func limit[T any](v []T, n int) []T {
	if len(v) > n {
		return v[:n]
	}
	return v
}

func fitDisplay(value string, width int) string {
	if width <= 0 {
		return ""
	}
	value = strings.Map(func(r rune) rune {
		if r < 0x20 || (r >= 0x7f && r < 0xa0) {
			return -1
		}
		return r
	}, value)
	value = runewidth.Truncate(value, width, "")
	return value + strings.Repeat(" ", width-runewidth.StringWidth(value))
}
func line(width int) { fmt.Println(strings.Repeat("-", width)) }
func displayWidth() int {
	_, width := terminal.Size(os.Stdout)
	if width <= 0 {
		width, _ = strconv.Atoi(os.Getenv("COLUMNS"))
	}
	if width <= 1 {
		return 120
	}
	return width - 1
}

func displayHeight() int {
	height, _ := terminal.Size(os.Stdout)
	if height <= 0 {
		height, _ = strconv.Atoi(os.Getenv("LINES"))
	}
	return height
}

func sqlPageLimits(height int) (typeRows, sessionRows int) {
	if height <= 0 {
		return 15, 30
	}
	available := height - 13
	if available < 2 {
		return 1, 1
	}
	typeRows = available / 3
	if typeRows < 1 {
		typeRows = 1
	}
	if typeRows > 5 {
		typeRows = 5
	}
	sessionRows = available - typeRows
	if sessionRows < 1 {
		sessionRows = 1
	}
	return typeRows, sessionRows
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
