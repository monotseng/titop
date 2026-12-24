package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"titop/internal/tidbsql"
)

type ashCSV struct {
	file   *os.File
	writer *csv.Writer
}

func newASHCSV(path string, header []string) (*ashCSV, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return nil, err
	}
	w := csv.NewWriter(f)
	w.UseCRLF = true
	if _, err = f.WriteString("\xef\xbb\xbf"); err == nil {
		err = w.Write(header)
	}
	w.Flush()
	if err == nil {
		err = w.Error()
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	log.Printf("ASH writing %s", path)
	return &ashCSV{f, w}, nil
}

type ashOutput struct {
	detail, dict *ashCSV
	seen         map[string]bool
}

func openASH(cfg config, at time.Time) (*ashOutput, error) {
	if err := os.MkdirAll(cfg.ashDir, 0700); err != nil {
		return nil, err
	}
	path := func(prefix string) string {
		return filepath.Join(cfg.ashDir, prefix+"_"+at.Format("20060102_150405")+".csv")
	}
	detail, err := newASHCSV(path("ash"), strings.Fields("SAMPLE_TIME INSTANCE SESSION_ID USER HOST DB COMMAND TIME STATE SQL_DIGEST MEM_MB DISK_MB"))
	if err != nil {
		return nil, err
	}
	out := &ashOutput{detail: detail}
	if !cfg.ashNoSQL {
		out.dict, err = newASHCSV(path("sql"), strings.Fields("SQL_DIGEST FIRST_SEEN DB SQL_TEXT"))
		if err != nil {
			detail.file.Close()
			return nil, err
		}
		out.seen = make(map[string]bool)
	}
	return out, nil
}

func (o *ashOutput) close() error {
	err := o.detail.file.Close()
	if o.dict != nil {
		err = errors.Join(err, o.dict.file.Close())
	}
	return err
}

var ashSpaces = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ")

// Keep spreadsheet formulas inert in fields supplied by database clients.
func ashText(s string) string {
	s = ashSpaces.Replace(s)
	if v := strings.TrimSpace(s); v != "" && strings.ContainsRune("=+-@", rune(v[0])) {
		return "'" + s
	}
	return s
}

func (o *ashOutput) write(at time.Time, rows []tidbsql.Session) error {
	stamp := at.Format(time.DateTime)
	mb := func(b int64) string { return fmt.Sprintf("%.6f", float64(b)/(1<<20)) }
	for _, r := range rows {
		if o.dict != nil && r.Digest != "" && !o.seen[r.Digest] && strings.TrimSpace(r.SQL) != "" {
			if err := o.dict.writer.Write([]string{ashText(r.Digest), stamp, ashText(r.Database), ashText(r.SQL)}); err != nil {
				return err
			}
			o.seen[r.Digest] = true
		}
		if err := o.detail.writer.Write([]string{stamp, ashText(r.Instance), strconv.FormatInt(r.ID, 10), ashText(r.User), ashText(r.Host), ashText(r.Database), ashText(r.Command), strconv.FormatInt(r.Seconds, 10), ashText(r.State), ashText(r.Digest), mb(r.Memory), mb(r.Disk)}); err != nil {
			return err
		}
	}
	for _, f := range []*ashCSV{o.dict, o.detail} {
		if f != nil {
			f.writer.Flush()
			if err := f.writer.Error(); err != nil {
				return err
			}
		}
	}
	return nil
}
