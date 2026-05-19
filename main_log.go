package main

import (
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/goclawgate/clawgate/auth"
)

var (
	teeStdoutWriter *os.File
	teeStderrWriter *os.File
	teeWG           sync.WaitGroup
)

// setupTeeLog opens CLAWGATE_LOG (if set) and tees every write to
// os.Stdout and os.Stderr into that file. The original destinations
// are preserved. Failure to open the file is non-fatal.
func setupTeeLog() {
	path := strings.TrimSpace(os.Getenv("CLAWGATE_LOG"))
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		fmt.Fprintf(os.Stderr, "CLAWGATE_LOG: cannot open %q: %v (continuing without file log)\n", path, err)
		return
	}
	// OpenFile's mode arg only applies when the file is *created*. If a
	// pre-existing log was 0644, it stays 0644. Force 0600 explicitly so
	// DEBUG dumps (which may include prompts / auth headers) aren't
	// readable by group/other. Best-effort: Windows ignores mode bits.
	_ = f.Chmod(0o600)
	fmt.Fprintf(f, "\n=== clawgate %s started at %s (pid %d) ===\n",
		auth.Version, time.Now().Format(time.RFC3339), os.Getpid())

	shared := &lockedWriter{w: f}
	teeStdoutWriter = teeFd(&os.Stdout, shared)
	teeStderrWriter = teeFd(&os.Stderr, shared)

	// The standard log package captured the *original* os.Stderr at
	// init time, so its default logger (used by http.Server.ErrorLog
	// and any library code via log.Default()) bypasses our swap.
	// Repoint it at the swapped os.Stderr so those writes get teed.
	log.SetOutput(os.Stderr)
}

// teeFd swaps *target with the write-end of a new pipe and spawns a
// drain goroutine. Returns the pipe writer for explicit close on exit.
func teeFd(target **os.File, shared io.Writer) *os.File {
	orig := *target
	pr, pw, err := os.Pipe()
	if err != nil {
		fmt.Fprintf(orig, "CLAWGATE_LOG: pipe failed: %v\n", err)
		return nil
	}
	*target = pw
	teeWG.Add(1)
	go drainPipe(pr, orig, shared)
	return pw
}

// drainPipe reads from pr and writes to each sink independently. On a
// per-sink write error, that sink is marked dead but the loop keeps
// consuming pr so future writes to the pipe never block on a full
// kernel buffer (~64 KiB). Loop exits when pr returns EOF (i.e., the
// matching pw was closed by flushTee).
func drainPipe(pr *os.File, orig io.Writer, shared io.Writer) {
	defer teeWG.Done()
	defer pr.Close()
	buf := make([]byte, 32*1024)
	origDead, sharedDead := false, false
	for {
		n, err := pr.Read(buf)
		if n > 0 {
			if !origDead && !writeFull(orig, buf[:n]) {
				origDead = true
			}
			if !sharedDead && !writeFull(shared, buf[:n]) {
				sharedDead = true
			}
		}
		if err != nil {
			return // io.EOF on close, or any read error
		}
	}
}

// writeFull writes p in full, looping on short writes. Returns true on
// success, false if the sink returned an error before all bytes were
// written (or returned n==0 with no error, which would otherwise spin).
// Mirrors the contract that io.Writer.Write may return n < len(p)
// alongside a non-nil error.
func writeFull(w io.Writer, p []byte) bool {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n > 0 {
			p = p[n:]
		}
		if err != nil {
			return false
		}
		if n == 0 {
			return false
		}
	}
	return true
}

// flushTee closes the pipe writers (sending EOF to the drain
// goroutines) and waits for them to finish. Idempotent: subsequent
// calls are no-ops, so it's safe to use both as `defer flushTee()`
// in main AND inside flushTeeAndExit on the fatal goroutine.
func flushTee() {
	if teeStdoutWriter != nil {
		teeStdoutWriter.Close()
		teeStdoutWriter = nil
	}
	if teeStderrWriter != nil {
		teeStderrWriter.Close()
		teeStderrWriter = nil
	}
	teeWG.Wait()
}

// flushTeeAndExit drains the tee then calls os.Exit. Use only from
// code paths where deferred cleanup in main() does not apply
// (e.g., the ListenAndServe fatal goroutine).
func flushTeeAndExit(code int) {
	flushTee()
	os.Exit(code)
}

// lockedWriter serializes writes from concurrent drain goroutines so
// stdout/stderr lines don't interleave mid-line in the log file.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}
