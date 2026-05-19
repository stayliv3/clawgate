package main

import (
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

var errBoom = errors.New("boom")

// shortWriter always reports a 1-byte write with no error, forcing
// writeFull to loop until the buffer is drained.
type shortWriter struct{}

func (shortWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return 1, nil
}

// errorWriter consumes one byte then reports an error, exercising the
// abort-on-error branch of writeFull.
type errorWriter struct{}

func (errorWriter) Write(p []byte) (int, error) { return 1, errBoom }

// zeroWriter never makes progress and never errors — without the
// spin-guard this would make writeFull loop forever.
type zeroWriter struct{}

func (zeroWriter) Write(p []byte) (int, error) { return 0, nil }

// Case A — writeFull partial-write contract.
func TestWriteFull(t *testing.T) {
	t.Run("accumulates short writes", func(t *testing.T) {
		if !writeFull(shortWriter{}, []byte("hello world")) {
			t.Fatal("writeFull should return true when a short writer eventually drains the buffer")
		}
	})
	t.Run("aborts on error", func(t *testing.T) {
		if writeFull(errorWriter{}, []byte("hello world")) {
			t.Fatal("writeFull should return false when the sink errors")
		}
	})
	t.Run("spin-guard on zero-progress writer", func(t *testing.T) {
		done := make(chan bool, 1)
		go func() { done <- writeFull(zeroWriter{}, []byte("data")) }()
		select {
		case ok := <-done:
			if ok {
				t.Fatal("writeFull should return false for a zero-progress writer")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("writeFull spun forever on a zero-progress writer")
		}
	})
}

// countingWriter records the total number of bytes written.
type countingWriter struct{ n int }

func (cw *countingWriter) Write(p []byte) (int, error) {
	cw.n += len(p)
	return len(p), nil
}

// failingWriter accepts writes until failAfter bytes have been taken,
// then errors on every subsequent write.
type failingWriter struct {
	written, failAfter int
}

func (fw *failingWriter) Write(p []byte) (int, error) {
	if fw.written >= fw.failAfter {
		return 0, errBoom
	}
	fw.written += len(p)
	return len(p), nil
}

// Case B — drainPipe keeps consuming the pipe after one sink dies.
func TestDrainPipeSurvivesDeadSink(t *testing.T) {
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	orig := &countingWriter{}
	shared := &failingWriter{failAfter: 4096}

	teeWG.Add(1)
	go drainPipe(pr, orig, shared)

	const total = 256 * 1024
	writeDone := make(chan error, 1)
	go func() {
		_, werr := pw.Write(make([]byte, total))
		pw.Close()
		writeDone <- werr
	}()

	select {
	case werr := <-writeDone:
		if werr != nil {
			t.Fatalf("pipe write failed: %v", werr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("pipe writer blocked — drainPipe stopped consuming after a sink died")
	}

	teeWG.Wait()
	if orig.n != total {
		t.Fatalf("orig sink received %d bytes, want %d", orig.n, total)
	}
}

// Case C — `clawgate --help` drains the tee into CLAWGATE_LOG.
func TestHelpFlushesTee(t *testing.T) {
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go not on PATH")
	}

	dir := t.TempDir()
	binName := "clawgate"
	if runtime.GOOS == "windows" {
		binName += ".exe"
	}
	bin := filepath.Join(dir, binName)
	if out, err := exec.Command(goBin, "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build failed: %v\n%s", err, out)
	}

	logPath := filepath.Join(dir, "cg.log")
	cmd := exec.Command(bin, "--help")
	cmd.Env = append(os.Environ(), "CLAWGATE_LOG="+logPath)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Run(); err != nil {
		t.Fatalf("clawgate --help exited non-zero: %v", err)
	}

	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("log file not created: %v", err)
	}
	s := string(data)
	for _, want := range []string{"Usage:", "clawgate -- Anthropic"} {
		if !strings.Contains(s, want) {
			t.Errorf("log missing %q\nlog contents:\n%s", want, s)
		}
	}
}
