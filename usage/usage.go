// Package usage records per-request token consumption to a local SQLite
// database so totals can be aggregated by day, month, or arbitrary time
// range. Only counts are stored (timestamp, model, input/output tokens,
// stream flag, status) — never prompt or response content.
package usage

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

// Record is a single request's token usage.
type Record struct {
	TS           int64
	Model        string
	OrigModel    string
	InputTokens  int
	OutputTokens int
	Stream       bool
	Status       int
}

// Recorder owns the SQLite handle and an async writer goroutine. Writes
// are sent over a buffered channel so the request path never blocks on
// disk I/O; if the buffer is full the record is dropped rather than
// stalling a response.
type Recorder struct {
	db   *sql.DB
	ch   chan Record
	wg   sync.WaitGroup
	once sync.Once
}

// New opens (creating if needed) the SQLite database at dbPath, ensures
// the schema exists, and starts the background writer.
func New(dbPath string) (*Recorder, error) {
	if dir := filepath.Dir(dbPath); dir != "" {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, err
	}
	// Single writer keeps SQLite happy without external locking.
	db.SetMaxOpenConns(1)
	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA busy_timeout=5000",
		"PRAGMA synchronous=NORMAL",
	} {
		if _, err := db.Exec(pragma); err != nil {
			db.Close()
			return nil, fmt.Errorf("set %s: %w", pragma, err)
		}
	}
	schema := `
CREATE TABLE IF NOT EXISTS usage(
  id            INTEGER PRIMARY KEY,
  ts            INTEGER NOT NULL,
  model         TEXT    NOT NULL DEFAULT '',
  orig_model    TEXT    NOT NULL DEFAULT '',
  input_tokens  INTEGER NOT NULL DEFAULT 0,
  output_tokens INTEGER NOT NULL DEFAULT 0,
  stream        INTEGER NOT NULL DEFAULT 0,
  status        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_usage_ts ON usage(ts);`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}

	r := &Recorder{db: db, ch: make(chan Record, 1024)}
	r.wg.Add(1)
	go r.loop()
	return r, nil
}

func (r *Recorder) loop() {
	defer r.wg.Done()
	stmt, err := r.db.Prepare(
		`INSERT INTO usage(ts,model,orig_model,input_tokens,output_tokens,stream,status)
		 VALUES(?,?,?,?,?,?,?)`)
	if err != nil {
		// Drain to avoid blocking senders even if we can't persist.
		for range r.ch {
		}
		return
	}
	defer stmt.Close()
	for rec := range r.ch {
		s := 0
		if rec.Stream {
			s = 1
		}
		_, _ = stmt.Exec(rec.TS, rec.Model, rec.OrigModel, rec.InputTokens, rec.OutputTokens, s, rec.Status)
	}
}

// Record enqueues a usage row. Non-blocking and nil-safe: if the
// recorder is disabled (nil) or the buffer is full, the call is a no-op.
func (r *Recorder) Record(rec Record) {
	if r == nil {
		return
	}
	if rec.TS == 0 {
		rec.TS = time.Now().Unix()
	}
	select {
	case r.ch <- rec:
	default: // buffer full — drop rather than block the response path
	}
}

// Close stops the writer and flushes any queued records.
func (r *Recorder) Close() {
	if r == nil {
		return
	}
	r.once.Do(func() { close(r.ch) })
	r.wg.Wait()
	r.db.Close()
}

// Agg is one aggregated row of the /usage query result.
type Agg struct {
	Bucket       string `json:"bucket"` // "" for total, "YYYY-MM-DD" for day, "YYYY-MM" for month
	Model        string `json:"model"`
	Requests     int64  `json:"requests"`
	InputTokens  int64  `json:"input_tokens"`
	OutputTokens int64  `json:"output_tokens"`
	TotalTokens  int64  `json:"total_tokens"`
}

// Query aggregates usage. group is "day", "month", or "total"; from/to
// are unix seconds (0 = unbounded); model filters by mapped model name
// (empty = all). Buckets use local time for day/month grouping.
func (r *Recorder) Query(from, to int64, group, model string) ([]Agg, error) {
	if r == nil {
		return nil, fmt.Errorf("usage stats disabled")
	}
	var bucketExpr string
	switch group {
	case "day":
		bucketExpr = "strftime('%Y-%m-%d', ts, 'unixepoch', 'localtime')"
	case "month":
		bucketExpr = "strftime('%Y-%m', ts, 'unixepoch', 'localtime')"
	case "total", "":
		bucketExpr = "''"
	default:
		return nil, fmt.Errorf("invalid group %q (use day|month|total)", group)
	}

	q := "SELECT " + bucketExpr + " AS bucket, model, COUNT(*), " +
		"COALESCE(SUM(input_tokens),0), COALESCE(SUM(output_tokens),0) " +
		"FROM usage WHERE 1=1"
	var args []interface{}
	if from > 0 {
		q += " AND ts >= ?"
		args = append(args, from)
	}
	if to > 0 {
		q += " AND ts < ?"
		args = append(args, to)
	}
	if model != "" {
		q += " AND model = ?"
		args = append(args, model)
	}
	q += " GROUP BY bucket, model ORDER BY bucket, model"

	rows, err := r.db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []Agg{}
	for rows.Next() {
		var a Agg
		if err := rows.Scan(&a.Bucket, &a.Model, &a.Requests, &a.InputTokens, &a.OutputTokens); err != nil {
			return nil, err
		}
		a.TotalTokens = a.InputTokens + a.OutputTokens
		out = append(out, a)
	}
	return out, rows.Err()
}
