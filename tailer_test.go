package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Short intervals keep these fast; the behaviour under test does not depend on
// the production values, only on poll < drain.
const (
	testPollInterval = 20 * time.Millisecond
	testDrainWindow  = 200 * time.Millisecond
	// Bound on any single wait for a line. Generous against the intervals above,
	// so a failure means the line is not coming rather than that it was slow.
	testLineTimeout = 5 * time.Second
)

func startTestTailer(t *testing.T, path string, fromStart bool) *tailer {
	t.Helper()

	tl := startTailer(path, fromStart, testPollInterval, testDrainWindow)
	t.Cleanup(tl.Stop)

	return tl
}

// expectLines receives exactly want, in order, failing with what arrived instead.
func expectLines(t *testing.T, tl *tailer, want ...string) {
	t.Helper()

	var got []string
	for len(got) < len(want) {
		select {
		case line, ok := <-tl.Lines:
			if !ok {
				t.Fatalf("Lines closed after %q, want %q", got, want)
			}
			got = append(got, line.Text)
		case <-time.After(testLineTimeout):
			t.Fatalf("timed out after %s with %q, want %q", testLineTimeout, got, want)
		}
	}

	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

// expectNoLine fails if anything arrives within the wait. Only used to prove a
// line is being held back, so the wait is a few polls, not a timeout.
func expectNoLine(t *testing.T, tl *tailer, wait time.Duration) {
	t.Helper()

	select {
	case line := <-tl.Lines:
		t.Fatalf("got unexpected line %q", line.Text)
	case <-time.After(wait):
	}
}

func writeFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatalf("could not write %s: %v", path, err)
	}
}

func appendFile(t *testing.T, path, body string) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("could not open %s: %v", path, err)
	}
	defer file.Close()
	if _, err := file.WriteString(body); err != nil {
		t.Fatalf("could not append to %s: %v", path, err)
	}
}

// waitForOpen gives the tailer time to open and seek before the test appends,
// for the tail-mode cases where a line written before the seek is skipped.
func waitForOpen() {
	time.Sleep(5 * testPollInterval)
}

func TestTailerSkipsExistingContentInTailMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\nold-2\n")

	tl := startTestTailer(t, path, false)
	waitForOpen()
	appendFile(t, path, "new-1\n")

	expectLines(t, tl, "new-1")
}

func TestTailerReadsExistingContentFromStart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\nold-2\n")

	tl := startTestTailer(t, path, true)
	appendFile(t, path, "new-1\n")

	expectLines(t, tl, "old-1", "old-2", "new-1")
}

func TestTailerHoldsAPartialLineUntilItsNewline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)
	appendFile(t, path, "half")
	expectNoLine(t, tl, 5*testPollInterval)

	appendFile(t, path, "-and-half\n")
	expectLines(t, tl, "half-and-half")
}

func TestTailerWaitsForAFileThatDoesNotExistYet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")

	// Tail mode: the file appearing later is new content, so all of it ships.
	tl := startTestTailer(t, path, false)
	waitForOpen()
	writeFile(t, path, "first\n")

	expectLines(t, tl, "first")
}

// The production failure: the file is renamed while the consumer is not
// receiving, so the tailer is blocked mid-handoff when the rename happens.
func TestTailerFollowsARenameWhileBlocked(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)

	var before []string
	for i := 0; i < 50; i++ {
		before = append(before, fmt.Sprintf("before-%d", i))
	}
	appendFile(t, path, strings.Join(before, "\n")+"\n")

	// Take one line so the tailer is certainly holding the next, then rotate
	// while nothing is receiving.
	expectLines(t, tl, before[0])
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "after-1\nafter-2\n")
	time.Sleep(10 * testPollInterval)

	expectLines(t, tl, append(before[1:], "after-1", "after-2")...)
}

// A writer that has not noticed the rotation keeps appending to the old file
// through its open handle. Those lines exist nowhere else.
func TestTailerDrainsLateWritesToTheRotatedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	appendFile(t, path, "early\n")
	expectLines(t, tl, "early")

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")

	// Let the tailer see the rotation before the late write lands, so this is
	// a write after detection, inside the drain window.
	time.Sleep(3 * testPollInterval)
	if _, err := lateWriter.WriteString("late\n"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "new\n")

	expectLines(t, tl, "late", "new")
}

func TestTailerFlushesAnUnterminatedLastLineOfARotatedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)
	appendFile(t, path, "complete\ncut-off")
	expectLines(t, tl, "complete")

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new\n")

	expectLines(t, tl, "cut-off", "new")
}

func TestTailerFollowsDeleteAndRecreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)
	appendFile(t, path, "one\n")
	expectLines(t, tl, "one")

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	// Long enough that the tailer sees the path missing, not just replaced.
	time.Sleep(testDrainWindow + 5*testPollInterval)
	writeFile(t, path, "two\n")

	expectLines(t, tl, "two")
}

func TestTailerRestartsAfterCopyTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)
	appendFile(t, path, "a fairly long line before truncation\n")
	expectLines(t, tl, "a fairly long line before truncation")

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	// The tailer must see the shrink before the file regrows past its offset;
	// a polling tailer cannot tell a truncate-and-regrow from an append.
	time.Sleep(5 * testPollInterval)
	appendFile(t, path, "short\n")

	expectLines(t, tl, "short")
}

func TestTailerStopDoesNotWaitForTheConsumer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "pending-1\npending-2\n")

	tl := startTailer(path, true, testPollInterval, testDrainWindow)
	// Give it time to block handing over pending-1, which nobody receives.
	time.Sleep(5 * testPollInterval)

	stopped := make(chan struct{})
	go func() {
		tl.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
	case <-time.After(testLineTimeout):
		t.Fatalf("Stop did not return within %s while a line was in flight", testLineTimeout)
	}

	for range tl.Lines {
		// Drains to closed; ranging proves Lines was closed.
	}
}
