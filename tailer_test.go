package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	log "github.com/sirupsen/logrus"
)

// Short intervals keep these fast; the behaviour under test does not depend on
// the production values, only on poll < drain.
const (
	testPollInterval = 20 * time.Millisecond
	// Long enough that nothing is retired early under -race; tests about
	// retirement timing use testShortDrainWindow instead.
	testDrainWindow      = time.Second
	testShortDrainWindow = 200 * time.Millisecond
	// Bound on any single wait for a line or signal. Generous against the
	// intervals above, so a failure means it is not coming rather than slow.
	testLineTimeout = 5 * time.Second
)

func startTestTailer(t *testing.T, path string, fromStart bool) *tailer {
	t.Helper()

	return startTestTailerWith(t, path, fromStart, testPollInterval, testDrainWindow)
}

func startTestTailerWith(t *testing.T, path string, fromStart bool, poll, drain time.Duration) *tailer {
	t.Helper()

	tl := startTailer(path, fromStart, poll, drain)
	t.Cleanup(tl.Stop)

	return tl
}

// logRecorder - a logrus hook keeping the messages logged for one path, so a
// test can wait on what the tailer reports instead of on elapsed time.
type logRecorder struct {
	path string

	mu       sync.Mutex
	messages []string
}

// recordLogs captures the tailer's log messages for path until the test ends.
// Call it before starting the tailer, so the tailer is stopped first.
func recordLogs(t *testing.T, path string) *logRecorder {
	t.Helper()

	r := &logRecorder{path: path}
	logger := log.StandardLogger()
	previous := make(log.LevelHooks)
	for level, hooks := range logger.Hooks {
		previous[level] = append([]log.Hook(nil), hooks...)
	}
	logger.AddHook(r)
	t.Cleanup(func() { logger.ReplaceHooks(previous) })

	return r
}

func (r *logRecorder) Levels() []log.Level { return log.AllLevels }

func (r *logRecorder) Fire(entry *log.Entry) error {
	if entry.Data["path"] != r.path {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, entry.Message)

	return nil
}

// count reports how many logged messages start with prefix.
func (r *logRecorder) count(prefix string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := 0
	for _, message := range r.messages {
		if strings.HasPrefix(message, prefix) {
			n++
		}
	}

	return n
}

// waitFor polls until at least n messages starting with prefix have been
// logged, failing with everything logged if the bound expires first.
func (r *logRecorder) waitFor(t *testing.T, prefix string, n int) {
	t.Helper()

	deadline := time.Now().Add(testLineTimeout)
	for r.count(prefix) < n {
		if time.Now().After(deadline) {
			r.mu.Lock()
			defer r.mu.Unlock()
			t.Fatalf("wanted %d log messages starting %q within %s, got %q", n, prefix, testLineTimeout, r.messages)
		}
		time.Sleep(time.Millisecond)
	}
}

// receiveLines collects n text lines, skipping End markers, failing with what
// arrived if the bound expires first.
func receiveLines(t *testing.T, tl *tailer, n int) []*tailLine {
	t.Helper()

	var got []*tailLine
	for len(got) < n {
		select {
		case line, ok := <-tl.Lines:
			if !ok {
				t.Fatalf("Lines closed after %q, want %d lines", texts(got), n)
			}
			if !line.End {
				got = append(got, line)
			}
		case <-time.After(testLineTimeout):
			t.Fatalf("timed out after %s with %q, want %d lines", testLineTimeout, texts(got), n)
		}
	}

	return got
}

func texts(lines []*tailLine) []string {
	out := make([]string, len(lines))
	for i, line := range lines {
		out[i] = line.Text
	}
	return out
}

// expectLines receives exactly want, in order, failing with what arrived instead.
func expectLines(t *testing.T, tl *tailer, want ...string) []*tailLine {
	t.Helper()

	got := receiveLines(t, tl, len(want))
	if strings.Join(texts(got), "\x00") != strings.Join(want, "\x00") {
		t.Fatalf("got %q, want %q", texts(got), want)
	}

	return got
}

// expectLinesUnordered is expectLines for lines from files read side by side,
// whose interleaving is not defined.
func expectLinesUnordered(t *testing.T, tl *tailer, want ...string) []*tailLine {
	t.Helper()

	got := receiveLines(t, tl, len(want))
	gotSorted := texts(got)
	wantSorted := append([]string(nil), want...)
	sort.Strings(gotSorted)
	sort.Strings(wantSorted)
	if strings.Join(gotSorted, "\x00") != strings.Join(wantSorted, "\x00") {
		t.Fatalf("got %q, want %q in any order", texts(got), want)
	}

	return got
}

// expectEnd waits for the End marker of source, failing on any text line first.
func expectEnd(t *testing.T, tl *tailer, source int) {
	t.Helper()

	select {
	case line, ok := <-tl.Lines:
		if !ok {
			t.Fatalf("Lines closed waiting for End of source %d", source)
		}
		if !line.End || line.Source != source {
			t.Fatalf("got %+v, want End of source %d", line, source)
		}
	case <-time.After(testLineTimeout):
		t.Fatalf("no End for source %d within %s", source, testLineTimeout)
	}
}

// expectNoLine fails if anything arrives within the wait. Only used to prove a
// line is being held back, so the wait is a few polls, not a timeout.
func expectNoLine(t *testing.T, tl *tailer, wait time.Duration) {
	t.Helper()

	select {
	case line, ok := <-tl.Lines:
		if !ok {
			t.Fatal("Lines closed while a line was expected to be held back")
		}
		t.Fatalf("got unexpected line %+v", line)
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

// waitForOpen waits for the tailer's first attempt to open the path, so a
// tail-mode test appends only after the seek past existing content.
func waitForOpen(t *testing.T, tl *tailer) {
	t.Helper()

	select {
	case <-tl.firstOpenAttempted:
	case <-time.After(testLineTimeout):
		t.Fatalf("tailer did not attempt to open its path within %s", testLineTimeout)
	}
}

func TestTailerSkipsExistingContentInTailMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\nold-2\n")

	tl := startTestTailer(t, path, false)
	waitForOpen(t, tl)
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
	waitForOpen(t, tl)
	writeFile(t, path, "first\n")

	expectLines(t, tl, "first")
}

// The production failure: the file is renamed while the consumer is not
// receiving, so the tailer is blocked mid-handoff when the rename happens.
func TestTailerFollowsARenameWhileBlocked(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)

	var before []string
	for i := 0; i < 50; i++ {
		before = append(before, fmt.Sprintf("before-%d", i))
	}
	appendFile(t, path, strings.Join(before, "\n")+"\n")

	// Take one line so the tailer is certainly holding the next, then rotate
	// while nothing is receiving, and wait for the tailer to follow the new
	// file while it is still blocked.
	expectLines(t, tl, before[0])
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "after-1\nafter-2\n")
	logs.waitFor(t, "Following file", 2)

	expectLinesUnordered(t, tl, append(before[1:], "after-1", "after-2")...)
}

// A writer that has not reopened keeps appending to the old file through its
// open handle - an application that only reopens its logs when it restarts
// does until then. Those lines exist nowhere else, and must arrive even though
// the new file is already being followed.
func TestTailerDrainsTheRotatedFileWhileFollowingTheNewOne(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	appendFile(t, path, "early\n")
	old := expectLines(t, tl, "early")[0].Source

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new-1\n")
	fresh := expectLines(t, tl, "new-1")[0].Source
	if fresh == old {
		t.Fatalf("old and new files share Source %d", old)
	}

	// The new file is being followed; the old one must still be read.
	if _, err := lateWriter.WriteString("late\n"); err != nil {
		t.Fatal(err)
	}
	if got := expectLines(t, tl, "late")[0].Source; got != old {
		t.Errorf("late line came from Source %d, want the old file's %d", got, old)
	}

	appendFile(t, path, "new-2\n")
	if got := expectLines(t, tl, "new-2")[0].Source; got != fresh {
		t.Errorf("new-2 came from Source %d, want the new file's %d", got, fresh)
	}
}

// Once a rotated file has been quiet for the drain window it is closed, and its
// End marker tells the consumer to retire whatever it kept for that file.
func TestTailerRetiresARotatedFileOnceQuiet(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailerWith(t, path, true, testPollInterval, testShortDrainWindow)
	appendFile(t, path, "old\n")
	old := expectLines(t, tl, "old")[0].Source

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")

	expectEnd(t, tl, old)
}

// A rotated file is not retired while it still has unread lines, however long
// ago the rotation was: quiet means nothing new to read, not time since rename.
//
// The backlog is put on the old file only once the new one is being followed,
// so it is the draining read that meets it, and it is more than one read batch,
// so that read stops short of EOF with lines still unread.
func TestTailerDoesNotRetireARotatedFileWithABacklog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	const drain = 500 * time.Millisecond
	tl := startTestTailerWith(t, path, true, testPollInterval, drain)

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	appendFile(t, path, "early\n")
	old := expectLines(t, tl, "early")[0].Source

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new-1\n")
	if got := expectLines(t, tl, "new-1")[0].Source; got == old {
		t.Fatalf("new file shares Source %d with the old one", old)
	}

	var backlog []string
	for i := 0; i < 3*tailReadBatch; i++ {
		backlog = append(backlog, fmt.Sprintf("backlog-%d", i))
	}
	if _, err := lateWriter.WriteString(strings.Join(backlog, "\n") + "\n"); err != nil {
		t.Fatal(err)
	}

	// Hold the consumer well past the drain window, then take everything.
	time.Sleep(3 * drain)

	var got []string
	deadline := time.After(testLineTimeout)
	for {
		select {
		case line, ok := <-tl.Lines:
			if !ok {
				t.Fatalf("Lines closed after %d backlog lines, want %d then End", len(got), len(backlog))
			}
			if line.Source != old {
				t.Fatalf("got %+v from another Source while draining the backlog", line)
			}
			if !line.End {
				got = append(got, line.Text)

				continue
			}
			if strings.Join(got, "\x00") != strings.Join(backlog, "\x00") {
				t.Fatalf("End of the old file after %d lines, want all %d backlog lines first", len(got), len(backlog))
			}

			return
		case <-deadline:
			t.Fatalf("timed out after %s with %d of %d backlog lines and no End", testLineTimeout, len(got), len(backlog))
		}
	}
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

	// The new file's line can arrive first; the cut-off one waits for the old
	// file's drain window, since a writer could still finish it.
	expectLinesUnordered(t, tl, "cut-off", "new")
}

func TestTailerFollowsDeleteAndRecreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	appendFile(t, path, "one\n")
	expectLines(t, tl, "one")

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	// The tailer must see the path missing, not just replaced.
	logs.waitFor(t, "File rotated", 1)
	writeFile(t, path, "two\n")

	expectLines(t, tl, "two")
}

func TestTailerRestartsAfterCopyTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	appendFile(t, path, "a fairly long line before truncation\n")
	expectLines(t, tl, "a fairly long line before truncation")

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	// The tailer must see the shrink before the file regrows past its offset;
	// a polling tailer cannot tell a truncate-and-regrow from an append.
	logs.waitFor(t, "File truncated", 1)
	appendFile(t, path, "short\n")

	expectLines(t, tl, "short")
}

// Truncation is only checked once reading has caught up, so complete lines the
// tailer has buffered but not sent survive it. The old content then ends: its
// unterminated tail ships, its End follows, and what is written after the
// truncation comes under a new Source, so a multi-line record from before
// cannot absorb lines from after.
func TestTailerCopyTruncateLosesNoBufferedLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")

	// More than one read batch, all small enough to sit in one buffer fill.
	var before []string
	for i := 0; i < tailReadBatch+100; i++ {
		before = append(before, fmt.Sprintf("t%03d", i))
	}
	writeFile(t, path, strings.Join(before, "\n")+"\ncut")

	tl := startTestTailer(t, path, true)
	// Take one line, so the tailer is holding the next with the rest buffered.
	old := expectLines(t, tl, before[0])[0].Source

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}

	expectLines(t, tl, before[1:]...)
	if got := expectLines(t, tl, "cut")[0]; got.Source != old {
		t.Errorf("the unterminated tail came from Source %d, want the old content's %d", got.Source, old)
	}
	expectEnd(t, tl, old)

	appendFile(t, path, "after\n")
	if got := expectLines(t, tl, "after")[0]; got.Source == old {
		t.Errorf("content written after the truncation shares Source %d with the content before", old)
	}
}

// Two rotations while the consumer is not receiving: app.log is renamed, a new
// one appears, and that is renamed away too before the consumer takes another
// line. The middle generation was only ever at the path while the tailer was
// blocked, so the tailer must look at the path while blocked or lose it.
func TestTailerKeepsEveryGenerationRotatedWhileBlocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "gen0-1\ngen0-2\n")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	// Take one line so the tailer is blocked handing over the next.
	expectLines(t, tl, "gen0-1")

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "gen1-1\n")
	logs.waitFor(t, "Following file", 2)

	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "gen2-1\n")
	logs.waitFor(t, "Following file", 3)

	got := expectLinesUnordered(t, tl, "gen0-2", "gen1-1", "gen2-1")
	sources := map[int]bool{}
	for _, line := range got {
		sources[line.Source] = true
	}
	if len(sources) != 3 {
		t.Errorf("three generations arrived under %d Sources, want 3", len(sources))
	}
}

// A consumer that is slow but never stalls - one line every few milliseconds,
// faster than the poll - never blocks a single send for a whole poll interval.
// The path must still be checked every poll interval across those sends, or a
// read batch can run for seconds without a look, and a file rotated in and out
// again within that time is lost. Here the middle generation is at the path
// for ten polls while the consumer takes a line every 5ms.
func TestTailerChecksThePathOnScheduleUnderASlowConsumer(t *testing.T) {
	const poll = 50 * time.Millisecond
	path := filepath.Join(t.TempDir(), "app.log")
	var gen0 []string
	for i := 0; i < 2000; i++ {
		gen0 = append(gen0, fmt.Sprintf("gen0-%04d", i))
	}
	writeFile(t, path, strings.Join(gen0, "\n")+"\n")

	logs := recordLogs(t, path)
	tl := startTestTailerWith(t, path, true, poll, testDrainWindow)

	var (
		mu       sync.Mutex
		received []*tailLine
		throttle = true
	)
	go func() {
		for line := range tl.Lines {
			mu.Lock()
			if !line.End {
				received = append(received, line)
			}
			slow := throttle
			mu.Unlock()
			if slow {
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(received)
	}
	waitCount := func(n int) {
		t.Helper()
		deadline := time.Now().Add(testLineTimeout)
		for count() < n {
			if time.Now().After(deadline) {
				t.Fatalf("received %d lines within %s, want %d", count(), testLineTimeout, n)
			}
			time.Sleep(time.Millisecond)
		}
	}

	// Well into the first read batch before rotating.
	waitCount(20)
	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "gen1-1\n")
	time.Sleep(10 * poll) // the operator's schedule: gen1 is at the path this long
	if err := os.Rename(path, path+".2"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "gen2-1\n")
	logs.waitFor(t, "Following file", 3)

	mu.Lock()
	throttle = false
	mu.Unlock()
	waitCount(len(gen0) + 2)

	mu.Lock()
	defer mu.Unlock()
	seen := map[string]bool{}
	for _, line := range received {
		seen[line.Text] = true
	}
	for _, want := range []string{"gen1-1", "gen2-1", gen0[len(gen0)-1]} {
		if !seen[want] {
			t.Errorf("%q never arrived", want)
		}
	}
}

// A retired file must not stay reachable through the draining list's spare
// capacity, holding its buffers for the life of the tailer.
func TestTailerDropsRetiredFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTailer(path, true, testPollInterval, testShortDrainWindow)
	appendFile(t, path, "old\n")
	old := expectLines(t, tl, "old")[0].Source
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	expectEnd(t, tl, old)

	// Stop waits for the run goroutine to exit, so its state can be read.
	tl.Stop()
	for i, f := range tl.draining[:cap(tl.draining)] {
		if i >= len(tl.draining) && f != nil {
			t.Errorf("draining list still references retired Source %d beyond its length", f.source)
		}
	}
}

func TestTailerStopDoesNotWaitForTheConsumer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "pending-1\npending-2\n")

	tl := startTailer(path, true, testPollInterval, testDrainWindow)
	// Once open it blocks handing over pending-1, which nobody receives.
	waitForOpen(t, tl)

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

// On shutdown everything already written must ship: the rest of the current
// file, the rest of any rotated file still draining, and unterminated final
// lines, which nothing will complete once fling exits. Then Lines closes.
func TestTailerFinishDeliversEverythingWrittenThenCloses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startTestTailer(t, path, true)

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	appendFile(t, path, "old-1\n")
	expectLines(t, tl, "old-1")
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new-1\n")
	expectLines(t, tl, "new-1")

	// Unread lines and an unterminated tail in both files, then shutdown.
	if _, err := lateWriter.WriteString("old-2\nold-partial"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "new-2\nnew-partial")
	tl.Finish()

	expectLinesUnordered(t, tl, "old-2", "old-partial", "new-2", "new-partial")

	select {
	case line, ok := <-tl.Lines:
		if ok {
			t.Fatalf("got %+v after everything was delivered, want Lines closed", line)
		}
	case <-time.After(testLineTimeout):
		t.Fatalf("Lines still open %s after Finish delivered everything", testLineTimeout)
	}
}

// expectClosed waits for Lines to close, failing on anything delivered first.
func expectClosed(t *testing.T, tl *tailer) {
	t.Helper()

	select {
	case line, ok := <-tl.Lines:
		if ok {
			t.Fatalf("got %+v, want Lines closed", line)
		}
	case <-time.After(testLineTimeout):
		t.Fatalf("Lines still open %s after Finish", testLineTimeout)
	}
}

// A file rotated in just before shutdown, while the tailer was blocked on the
// consumer, is still shipped: Finish looks at the path before deciding it is
// done. The poll interval is longer than the test, so nothing else looks.
func TestTailerFinishPicksUpAFileRotatedInJustBefore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\nold-2\n")

	tl := startTestTailerWith(t, path, true, time.Hour, time.Hour)
	expectLines(t, tl, "old-1")

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new-1\n")
	tl.Finish()

	expectLinesUnordered(t, tl, "old-2", "new-1")
	expectClosed(t, tl)
}

// The same for a copytruncate just before shutdown.
func TestTailerFinishPicksUpATruncationJustBefore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a fairly long line 1\na fairly long line 2\n")

	tl := startTestTailerWith(t, path, true, time.Hour, time.Hour)
	old := expectLines(t, tl, "a fairly long line 1")[0].Source

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "after\n")
	tl.Finish()

	expectLines(t, tl, "a fairly long line 2")
	expectEnd(t, tl, old)
	if got := expectLines(t, tl, "after")[0]; got.Source == old {
		t.Errorf("content after the truncation shares Source %d with the content before", old)
	}
	expectClosed(t, tl)
}

// The tests above block the tailer in send, so its ordinary loop does the work
// once the consumer resumes. These two start from a tailer that has read
// everything and is asleep at EOF, with nothing buffered and no partial line:
// only the finish itself can notice what changed. The poll interval is longer
// than the test, so a tailer that went back to sleep instead of reading what
// it had just found would time out.

// startSleepyTailer starts a tailer that polls once an hour and reports each
// time it goes to sleep with everything read.
func startSleepyTailer(t *testing.T, path string) (*tailer, <-chan struct{}) {
	t.Helper()

	asleep := make(chan struct{}, 1)
	tl := newTailerState(path, true, time.Hour, time.Hour, nil)
	tl.asleep = func() {
		select {
		case asleep <- struct{}{}:
		default:
		}
	}
	tl.start()
	t.Cleanup(tl.Stop)

	return tl, asleep
}

// waitAsleep waits for the tailer to go to sleep with everything read.
func waitAsleep(t *testing.T, asleep <-chan struct{}) {
	t.Helper()

	select {
	case <-asleep:
	case <-time.After(testLineTimeout):
		t.Fatalf("tailer did not go to sleep within %s", testLineTimeout)
	}
}

func TestTailerFinishPicksUpATruncationWhileIdle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a fairly long line 1\na fairly long line 2\n")

	tl, asleep := startSleepyTailer(t, path)
	old := expectLines(t, tl, "a fairly long line 1", "a fairly long line 2")[0].Source
	waitAsleep(t, asleep)

	if err := os.Truncate(path, 0); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path, "after\n")
	tl.Finish()

	expectEnd(t, tl, old)
	if got := expectLines(t, tl, "after")[0]; got.Source == old {
		t.Errorf("content after the truncation shares Source %d with the content before", old)
	}
	expectClosed(t, tl)
}

func TestTailerFinishPicksUpAFileRotatedInWhileIdle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\n")

	tl, asleep := startSleepyTailer(t, path)
	expectLines(t, tl, "old-1")
	waitAsleep(t, asleep)

	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	appendFile(t, path+".0", "old-2\n")
	writeFile(t, path, "new-1\n")
	tl.Finish()

	expectLinesUnordered(t, tl, "old-2", "new-1")
	expectClosed(t, tl)
}

// A finish that cannot open the file rotated in - here EACCES - must not give
// up on it: it keeps trying until the open succeeds (or shutdown's own
// deadline stops the tailer), rather than closing Lines with that file unread.
func TestTailerFinishRetriesAReplacementItCannotOpen(t *testing.T) {
	requirePermissions(t)
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old-1\n")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	expectLines(t, tl, "old-1")

	// Unreadable before it is at the path: written and chmodded in place, the
	// tailer could open it in between.
	replacement := path + ".new"
	writeFile(t, replacement, "new-1\n")
	chmod(t, replacement, 0)
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	logs.waitFor(t, "Couldn't open file to tail", 1)
	tl.Finish()

	expectNoLine(t, tl, 10*testPollInterval)
	chmod(t, path, 0644)

	expectLines(t, tl, "new-1")
	expectClosed(t, tl)
}

// Finish takes its snapshot at the next line boundary, even in the middle of a
// read batch, not after up to tailReadBatch more lines. Here it is seen while
// the tailer is blocked handing over line 1; by the time line 2 has been
// received the snapshot is certainly taken, so lines appended then are past
// it and are not waited for.
func TestTailerFinishSnapshotsMidBatch(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	var before []string
	for i := 0; i < 300; i++ {
		before = append(before, fmt.Sprintf("before-%03d", i))
	}
	writeFile(t, path, strings.Join(before, "\n")+"\n")

	tl := startTestTailerWith(t, path, true, time.Hour, time.Hour)
	expectLines(t, tl, before[0])
	tl.Finish()
	expectLines(t, tl, before[1], before[2])

	var after []string
	for i := 0; i < 300; i++ {
		after = append(after, fmt.Sprintf("after-%03d", i))
	}
	appendFile(t, path, strings.Join(after, "\n")+"\n")

	expectLines(t, tl, before[3:]...)
	expectClosed(t, tl)
}

// A finishing file is done once reading reaches its target with no line
// crossing it still open - and only once it has a target at all. A line that
// crosses the target and keeps growing cannot hold the finish open: at the cap
// its start ships as Truncated, and a file discarding the rest of such a line
// is done once it reaches its target.
func TestFollowedFileFinishedAtItsTarget(t *testing.T) {
	for _, tc := range []struct {
		name       string
		consumed   int64
		partial    int
		discarding bool
		noTarget   bool
		want       bool
	}{
		{"at target, nothing pending", 10, 0, false, false, true},
		{"line crossing the target still open", 20, 15, false, false, false},
		{"discarding a truncated line past the target", 20, 0, true, false, true},
		{"discarding a truncated line short of the target", 8, 0, true, false, false},
		{"short of the target", 8, 0, false, false, false},
		{"no target taken yet", 10, 0, false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &followedFile{
				target:     10,
				hasTarget:  !tc.noTarget,
				consumed:   tc.consumed,
				partial:    []byte(strings.Repeat("p", tc.partial)),
				discarding: tc.discarding,
			}
			if got := f.finished(); got != tc.want {
				t.Errorf("finished() = %v, want %v", got, tc.want)
			}
		})
	}
}

// failingReader fails every read, as a file on a failing disk would.
type failingReader struct{}

func (failingReader) Read([]byte) (int, error) { return 0, syscall.EIO }

// endlessLines is a reader that never reaches EOF, so a read batch over it
// ends full rather than at EOF.
type endlessLines struct{}

func (endlessLines) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = "l\n"[i%2]
	}

	return len(p), nil
}

// A read error clears with the first read that succeeds, not only once reading
// reaches EOF: a file busy enough never to reach EOF must not stay failed.
func TestTailerClearsAReadErrorOnAnySuccessfulRead(t *testing.T) {
	tl := newTailerState(filepath.Join(t.TempDir(), "app.log"), true, testPollInterval, testDrainWindow, nil)
	go func() {
		for range tl.Lines {
		}
	}()
	defer close(tl.Lines)

	f := &followedFile{reader: bufio.NewReader(endlessLines{}), readErr: "an earlier failure"}
	if res, ok := tl.read(f); !ok || res != readBatchFull {
		t.Fatalf("read = %v, %v; want a full batch", res, ok)
	}
	if f.readErr != "" {
		t.Errorf("readErr still %q after a successful read", f.readErr)
	}
}

// Handing over a truncated line can block. A draining file must not then be
// judged at EOF by the read made before that wait: a late write during it
// would be left unread when the file is retired.
func TestTailerDoesNotRetireOnAnEOFSeenBeforeABlockedSend(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	const drain = 200 * time.Millisecond
	tl := startCappedTailer(t, path, 16, testPollInterval, drain)

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	appendFile(t, path, "early\n")
	old := expectLines(t, tl, "early")[0].Source
	if err := os.Rename(path, path+".0"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new\n")
	expectLines(t, tl, "new")

	// 20 bytes with no newline: the first 16 ship truncated, a send that
	// blocks because nothing is receiving, and the read that found them also
	// found EOF.
	if _, err := lateWriter.WriteString(strings.Repeat("y", 20)); err != nil {
		t.Fatal(err)
	}
	// Outlast the drain window while blocked, then end that line and write
	// another.
	time.Sleep(3 * drain)
	if _, err := lateWriter.WriteString("late\nnext\n"); err != nil {
		t.Fatal(err)
	}

	expectRun(t, tl, 'y', 16, true)
	if got := expectWhole(t, tl, "next")[0]; got.Source != old {
		t.Errorf("next came from Source %d, want the old file's %d", got.Source, old)
	}
	expectEnd(t, tl, old)
}

// A file that is written continuously never reaches EOF. Finish still
// completes: it delivers what was written when it began, at least, and stops.
// The consumer is throttled below the writer's rate, so the tailer is never
// at EOF and only the snapshot can end it.
func TestTailerFinishCompletesAgainstAWriterThatKeepsWriting(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	var (
		mu      sync.Mutex
		written int
	)
	stopWriting := make(chan struct{})
	writerDone := make(chan struct{})
	writer, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(writerDone)
		defer writer.Close()
		for n := 0; ; {
			select {
			case <-stopWriting:
				return
			default:
			}
			var chunk strings.Builder
			for i := 0; i < 50; i++ {
				fmt.Fprintf(&chunk, "w%07d\n", n+i)
			}
			if _, err := writer.WriteString(chunk.String()); err != nil {
				return
			}
			n += 50
			mu.Lock()
			written = n
			mu.Unlock()
			time.Sleep(time.Millisecond)
		}
	}()
	t.Cleanup(func() {
		close(stopWriting)
		<-writerDone
	})

	tl := startTestTailer(t, path, true)
	expectLines(t, tl, "w0000000")

	mu.Lock()
	writtenBeforeFinish := written
	mu.Unlock()
	tl.Finish()

	received := 1
	deadline := time.After(testLineTimeout)
	for {
		select {
		case line, ok := <-tl.Lines:
			if !ok {
				if received < writtenBeforeFinish {
					t.Fatalf("Lines closed after %d lines, want at least the %d written before Finish", received, writtenBeforeFinish)
				}

				return
			}
			if want := fmt.Sprintf("w%07d", received); line.Text != want {
				t.Fatalf("line %d is %q, want %q", received, line.Text, want)
			}
			received++
			if received%10 == 0 {
				time.Sleep(time.Millisecond)
			}
		case <-deadline:
			t.Fatalf("Finish had not completed after %s against a continuous writer; %d lines received, %d written before Finish", testLineTimeout, received, writtenBeforeFinish)
		}
	}
}

// requirePermissions fails a test that provokes errors with chmod when run as
// root, where permission bits are not enforced and nothing would be provoked.
func requirePermissions(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Fatal("this test provokes EACCES with chmod, which root bypasses; run go test as an unprivileged user")
	}
}

func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("could not chmod %s: %v", path, err)
	}
}

// A stat of the path can fail for reasons that say nothing about rotation - a
// permission change on the directory, a stale NFS handle. The open file is
// still the one at the path, so it must be kept, not reopened from the start.
func TestTailerKeepsItsFileThroughATransientStatError(t *testing.T) {
	requirePermissions(t)
	dir := filepath.Join(t.TempDir(), "logs")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "a\nb\n")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	expectLines(t, tl, "a", "b")

	chmod(t, dir, 0)
	t.Cleanup(func() { os.Chmod(dir, 0755) })
	logs.waitFor(t, "Couldn't check tailed path", 1)
	chmod(t, dir, 0755)

	// The next line is the new one: nothing replayed, nothing ended.
	appendFile(t, path, "c\n")
	got := expectLines(t, tl, "c")
	if got[0].Source != 0 {
		t.Errorf("c came from Source %d, want the original file's 0", got[0].Source)
	}
	if n := logs.count("File rotated"); n != 0 {
		t.Errorf("a stat error was treated as rotation %d times", n)
	}
	// Logged when the state changed, not on every poll while it lasted.
	if n := logs.count("Couldn't check tailed path"); n != 1 {
		t.Errorf("stat error logged %d times, want once", n)
	}
}

// A finish must not trust a path check that failed. With the directory hidden
// the path cannot be statted, which says nothing about whether the file there
// is still the one open; the finish keeps checking until it can tell, and a
// file rotated in meanwhile is read. The rotation is made through the working
// directory, which needs no search permission on the hidden parent.
func TestTailerFinishRetriesAFailedPathCheck(t *testing.T) {
	requirePermissions(t)
	base := t.TempDir()
	dir := filepath.Join(base, "logs")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "old-1\n")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	expectLines(t, tl, "old-1")

	t.Chdir(dir)
	chmod(t, base, 0)
	t.Cleanup(func() { os.Chmod(base, 0755) })
	logs.waitFor(t, "Couldn't check tailed path", 1)
	tl.Finish()

	if err := os.Rename("app.log", "app.log.0"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile("app.log", []byte("new-1\n"), 0644); err != nil {
		t.Fatal(err)
	}
	chmod(t, base, 0755)

	expectLines(t, tl, "new-1")
	expectClosed(t, tl)
}

// In tail mode only the content present at startup is skipped. A first open
// that fails for a reason other than the file not existing - here EACCES - must
// still skip it once the open succeeds, not replay the whole file.
func TestTailerDoesNotReplayAfterAFailedFirstOpenInTailMode(t *testing.T) {
	requirePermissions(t)
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "old\n")
	chmod(t, path, 0)

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, false)
	waitForOpen(t, tl)
	logs.waitFor(t, "Couldn't open file to tail", 1)

	chmod(t, path, 0644)
	logs.waitFor(t, "Following file", 1)
	appendFile(t, path, "new\n")

	expectLines(t, tl, "new")
	if n := logs.count("Couldn't open file to tail"); n != 1 {
		t.Errorf("open error logged %d times, want once", n)
	}
}

// A file moved away and back is the same file. Once it is at the path again it
// is followed from where reading had got to, under its original Source.
func TestTailerReadoptsAFileMovedAwayAndBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	expectLines(t, tl, "a")

	if err := os.Rename(path, path+".moved"); err != nil {
		t.Fatal(err)
	}
	logs.waitFor(t, "File rotated", 1)
	if err := os.Rename(path+".moved", path); err != nil {
		t.Fatal(err)
	}
	logs.waitFor(t, "Following file", 2)

	appendFile(t, path, "b\n")
	if got := expectLines(t, tl, "b")[0]; got.Source != 0 {
		t.Errorf("b came from Source %d, want the original 0", got.Source)
	}
}

// expectRun receives one line and checks it is n copies of c and whether it was
// truncated, reporting lengths rather than kilobytes of text on failure.
func expectRun(t *testing.T, tl *tailer, c byte, n int, truncated bool) {
	t.Helper()

	line := receiveLines(t, tl, 1)[0]
	if len(line.Text) != n || strings.Trim(line.Text, string(c)) != "" {
		t.Fatalf("got a %d-byte line (%.20q...), want %d bytes of %q", len(line.Text), line.Text, n, c)
	}
	if line.Truncated != truncated {
		t.Fatalf("%d bytes of %q arrived with Truncated %v, want %v", n, c, line.Truncated, truncated)
	}
}

// expectWhole receives exactly want, in order, none of it truncated.
func expectWhole(t *testing.T, tl *tailer, want ...string) []*tailLine {
	t.Helper()

	got := expectLines(t, tl, want...)
	for _, line := range got {
		if line.Truncated {
			t.Fatalf("%q arrived marked Truncated", line.Text)
		}
	}

	return got
}

// startCappedTailer starts a tailer whose line cap is maxLine, so cap
// behaviour can be tested without writing large lines.
func startCappedTailer(t *testing.T, path string, maxLine int, poll, drain time.Duration) *tailer {
	t.Helper()

	tl := newTailerState(path, true, poll, drain, nil)
	tl.maxLine = maxLine
	tl.start()
	t.Cleanup(tl.Stop)

	return tl
}

// testMaxLine is several times the reader's buffer, so an over-cap line spans
// many buffer fills, as it does in production.
const testMaxLine = 64 << 10

// A line longer than the cap arrives once, as its first cap bytes marked
// Truncated; the rest of it is discarded, and the next line is untouched.
func TestTailerTruncatesALineOverTheCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startCappedTailer(t, path, testMaxLine, testPollInterval, testDrainWindow)

	appendFile(t, path, strings.Repeat("x", 3*testMaxLine+7)+"\nnext\n")
	expectRun(t, tl, 'x', testMaxLine, true)
	expectWhole(t, tl, "next")
}

// An unterminated line that outgrows the cap is truncated as soon as it does,
// not held without limit; what follows up to its newline is discarded however
// long it takes to arrive, and the line after it is normal.
func TestTailerTruncatesAnUnterminatedLineOverTheCap(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startCappedTailer(t, path, testMaxLine, testPollInterval, testDrainWindow)

	appendFile(t, path, strings.Repeat("y", testMaxLine+5))
	expectRun(t, tl, 'y', testMaxLine, true)

	appendFile(t, path, strings.Repeat("y", 2*testMaxLine))
	expectNoLine(t, tl, 5*testPollInterval)
	appendFile(t, path, "yyy\nafter\n")
	expectWhole(t, tl, "after")
}

// A line of exactly the cap is whole: not truncated, and not followed by an
// empty line.
func TestTailerDeliversALineOfExactlyTheCapWhole(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	tl := startCappedTailer(t, path, testMaxLine, testPollInterval, testDrainWindow)

	appendFile(t, path, strings.Repeat("z", testMaxLine)+"\nafter\n")
	expectRun(t, tl, 'z', testMaxLine, false)
	expectWhole(t, tl, "after")
}

// newTailer takes the cap per input; zero or less means the default, 960 KiB,
// which leaves room under a 1 MiB NATS payload for the JSON envelope.
func TestNewTailerLineCap(t *testing.T) {
	dir := t.TempDir()
	for _, tc := range []struct{ given, want int }{{0, tailMaxLine}, {-1, tailMaxLine}, {1000, 1000}} {
		tl := newTailer(filepath.Join(dir, "app.log"), true, tc.given, nil)
		tl.Stop()
		if tl.maxLine != tc.want {
			t.Errorf("newTailer with cap %d: maxLine %d, want %d", tc.given, tl.maxLine, tc.want)
		}
	}
	if tailMaxLine != 983040 {
		t.Errorf("default cap is %d, want 960 KiB (983040)", tailMaxLine)
	}
}

// A glob can match a named pipe. Opening one with no writer blocks, and a
// tailer stuck in open cannot see Stop, which would eat shutdown's grace
// period. The open must not block, and a file that is not a regular file is
// refused with an error logged once.
func TestTailerRefusesANamedPipeWithoutBlocking(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	if err := syscall.Mkfifo(path, 0644); err != nil {
		t.Fatalf("could not make a FIFO: %v", err)
	}

	logs := recordLogs(t, path)
	tl := startTailer(path, true, testPollInterval, testDrainWindow)

	logs.waitFor(t, notRegularMessage, 1)
	stopped := make(chan struct{})
	go func() {
		tl.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(testLineTimeout):
		// The open blocked. Unblock it with a writer so the tailer can exit
		// before the test returns: non-blocking, so the writer itself cannot
		// hang, and retried until the tailer has gone, so nothing is leaked.
		for deadline := time.Now().Add(testLineTimeout); time.Now().Before(deadline) && !isClosed(stopped); {
			if w, err := os.OpenFile(path, os.O_WRONLY|syscall.O_NONBLOCK, 0); err == nil {
				w.Close()
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("Stop did not return within %s with a FIFO at the path", testLineTimeout)
	}
	if n := logs.count(notRegularMessage); n != 1 {
		t.Errorf("refusal logged %d times, want once", n)
	}
}

// notRegularMessage - how a tailer reports a path holding something other than
// a regular file.
const notRegularMessage = "Path is not a regular file"

// mkfifo makes a named pipe at path.
func mkfifo(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0644); err != nil {
		t.Fatalf("could not make a FIFO: %v", err)
	}
}

// Refusing a named pipe must not touch it. Opening one for reading, even
// without blocking, completes the open of a writer waiting for a reader - and
// closing it again leaves that writer with a pipe whose reader is gone, so its
// next write fails with EPIPE (or kills it with SIGPIPE). A tailer polling the
// path did that on every poll. The writer must still be waiting after many
// polls, and once a real reader comes along it writes without error.
func TestTailerDoesNotDisturbAWriterWaitingOnANamedPipe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	mkfifo(t, path)

	type opened struct {
		err error
		w   *os.File
	}
	writerOpen := make(chan opened, 1)
	go func() {
		w, err := os.OpenFile(path, os.O_WRONLY, 0) // blocks until a reader opens
		writerOpen <- opened{err, w}
	}()

	sleeps := make(chan struct{}, 100)
	tl := newTailerState(path, true, testPollInterval, testDrainWindow, nil)
	tl.asleep = func() {
		select {
		case sleeps <- struct{}{}:
		default:
		}
	}
	tl.start()
	t.Cleanup(tl.Stop)

	// Each sleep follows an attempt to open the path.
	for i := 0; i < 5; i++ {
		waitAsleep(t, sleeps)
	}
	select {
	case got := <-writerOpen:
		if got.w != nil {
			got.w.Close()
		}
		t.Fatalf("writer's open completed (err %v) with only the tailer looking at the FIFO: the tailer opened it", got.err)
	default:
	}

	// Release the writer with a reader of our own, kept open while it writes.
	reader, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	var got opened
	select {
	case got = <-writerOpen:
	case <-time.After(testLineTimeout):
		t.Fatalf("writer's open did not complete within %s of a reader opening the FIFO", testLineTimeout)
	}
	if got.err != nil {
		t.Fatalf("writer's open failed: %v", got.err)
	}
	defer got.w.Close()
	if _, err := got.w.WriteString("x\n"); err != nil {
		t.Errorf("writer's first write failed (%v): the tailer opened and closed the FIFO under it", err)
	}
	// The tailer is still polling the path: the writer must keep working.
	for i := 0; i < 3; i++ {
		waitAsleep(t, sleeps)
	}
	if _, err := got.w.WriteString("y\n"); err != nil {
		t.Errorf("writer's later write failed (%v) while the tailer polled the FIFO", err)
	}
}

// A named pipe at the path is not input waiting to be read: Finish completes
// rather than waiting for an open that will never succeed.
func TestTailerFinishCompletesWithANamedPipeAtThePath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	mkfifo(t, path)

	logs := recordLogs(t, path)
	tl := startTestTailer(t, path, true)
	logs.waitFor(t, notRegularMessage, 1)

	tl.Finish()
	expectClosed(t, tl)
}

// The glob watcher does not start a tailer on a named pipe, and does not write
// the name off either: a regular file later at that name is picked up.
func TestGlobWatchSkipsANamedPipe(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	mkfifo(t, path)

	watch := newGlobWatch(newFileRegistry())
	for i := 0; i < 2; i++ {
		if got := watch.newPaths([]string{path}); len(got) != 0 {
			t.Fatalf("scan %d started %q on a FIFO, want nothing", i, got)
		}
	}

	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "regular\n")
	if got := watch.newPaths([]string{path}); len(got) != 1 || got[0] != path {
		t.Errorf("scan after a regular file replaced the FIFO started %q, want [%s]", got, path)
	}
}

// A read error is not EOF: until reads succeed again the file may hold lines
// that have not been read, so Finish must not treat it as done. A regular file
// that fails reads is hard to come by portably (a directory used to do, but is
// now refused at open), so the tailer is handed a real file whose reader fails.
func TestTailerFinishDoesNotTreatAReadErrorAsEOF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}

	logs := recordLogs(t, path)
	tl := newTailerState(path, true, testPollInterval, testDrainWindow, nil)
	tl.current = &followedFile{file: file, info: info, reader: bufio.NewReader(failingReader{}), lastRead: time.Now()}
	tl.start()
	t.Cleanup(tl.Stop)
	logs.waitFor(t, "Error reading tailed file", 1)

	tl.Finish()
	select {
	case line, ok := <-tl.Lines:
		if !ok {
			t.Fatal("Finish completed while the file was failing to read")
		}
		t.Fatalf("got unexpected line %+v", line)
	case <-time.After(10 * testPollInterval):
	}

	// Logged when the error started, not on every retry.
	if n := logs.count("Error reading tailed file"); n != 1 {
		t.Errorf("read error logged %d times, want once", n)
	}
}

// A glob watcher asks the registry before starting a tailer on a newly matched
// path. A file rotated to a name the glob matches must read as owned for as
// long as the tailer that followed it is still draining it. Once that tailer
// has retired it, it is no longer owned but is remembered as shipped - and
// both are already true by the time End arrives, so a caller acting on End
// sees the registry's final word.
func TestTailerRegistryOwnsAFileWhileItDrains(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	const drain = 300 * time.Millisecond
	registry := newFileRegistry()
	tl := startRegisteredTailer(path, true, testPollInterval, drain, registry)
	t.Cleanup(tl.Stop)

	appendFile(t, path, "old\n")
	old := expectLines(t, tl, "old")[0].Source
	if !registry.owns(path) {
		t.Fatal("registry does not own the file being followed")
	}

	rotated := path + ".1"
	if err := os.Rename(path, rotated); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new\n")
	expectLines(t, tl, "new")

	if !registry.owns(rotated) {
		t.Error("registry does not own the rotated file while it is draining")
	}
	if !registry.owns(path) {
		t.Error("registry does not own the new file at the path")
	}

	expectEnd(t, tl, old)
	if registry.owns(rotated) {
		t.Error("registry still owns the rotated file after it was retired")
	}
	if !registry.taken(rotated) {
		t.Error("registry does not remember the retired file as shipped")
	}
}

func statFile(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// registryFile opens path as a tailer would, for claiming in a registry.
func registryFile(t *testing.T, path string) *followedFile {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	// As if read to the end: a file is remembered as shipped only once it has
	// shipped something.
	return &followedFile{file: file, info: info, consumed: info.Size()}
}

// A file is held by one tailer of a group at a time: a sibling's claim on the
// same file - under any name - is refused until the holder lets go.
func TestFileRegistryClaimIsExclusive(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "app.log")
	writeFile(t, path, "content\n")
	if err := os.Link(path, filepath.Join(dir, "app.log.1")); err != nil {
		t.Fatal(err)
	}

	registry := newFileRegistry()
	a, b := &tailer{}, &tailer{}
	held := registryFile(t, path)
	if err := registry.claim(a, held); err != nil {
		t.Fatalf("first claim refused: %v", err)
	}
	if err := registry.claim(b, registryFile(t, filepath.Join(dir, "app.log.1"))); !errors.Is(err, errFileTaken) {
		t.Errorf("sibling's claim on the same file: %v, want errFileTaken", err)
	}
	again := registryFile(t, path)
	if err := registry.claim(a, again); err != nil {
		t.Errorf("holder's own second claim refused: %v", err)
	}
	if !registry.taken(path) {
		t.Error("a held file is not taken")
	}

	registry.release(held)
	registry.release(again)
	if registry.taken(path) {
		t.Error("a released file, never shipped, is still taken")
	}
	if err := registry.claim(b, registryFile(t, path)); err != nil {
		t.Errorf("claim after release refused: %v", err)
	}
}

// A retired file is remembered as shipped - by inode and its first bytes - and
// stays taken after its tailer lets go, so a later rename into a name the glob
// matches does not ship it again. Appending to it or touching it changes
// neither, so it stays taken and a sibling's claim is refused. The same inode
// holding different content, larger or smaller, is a new file: not taken, and
// a claim on it succeeds and drops the old record.
func TestFileRegistryRemembersShippedFiles(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "content\n")

	registry := newFileRegistry()
	a, b := &tailer{}, &tailer{}
	f := registryFile(t, path)
	if err := registry.claim(a, f); err != nil {
		t.Fatal(err)
	}
	registry.retire(f)

	if registry.owns(path) {
		t.Error("a retired file is still owned")
	}
	if !registry.taken(path) {
		t.Error("a retired file is not remembered as shipped")
	}

	appendFile(t, path, "more\n")
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(path, later, later); err != nil {
		t.Fatal(err)
	}
	if !registry.taken(path) {
		t.Error("a shipped file appended to and touched since is not taken")
	}
	if err := registry.claim(b, registryFile(t, path)); !errors.Is(err, errFileShipped) {
		t.Errorf("claim on a shipped file appended to: %v, want errFileShipped", err)
	}

	for _, body := range []string{"CONTENT\nand more\n", "c\n"} {
		rewriteInPlace(t, path, body)
		if registry.taken(path) {
			t.Errorf("shipped inode rewritten with %q is still taken", body)
		}
	}
	if err := registry.claim(b, registryFile(t, path)); err != nil {
		t.Errorf("claim on a shipped inode with different content: %v, want nil", err)
	}
	if n := shippedCount(registry); n != 0 {
		t.Errorf("registry still remembers %d shipped files after the inode was claimed for new content", n)
	}
}

// Only a file that shipped something is remembered: an empty one says nothing
// about what it will hold, and remembering it would refuse its later content.
func TestFileRegistryDoesNotRememberAFileThatShippedNothing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "")

	registry := newFileRegistry()
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	registry.retire(f)
	appendFile(t, path, "later\n")
	if registry.taken(path) || shippedCount(registry) != 0 {
		t.Error("a file retired having shipped nothing is remembered as shipped")
	}
}

// The fingerprint covers at most fingerprintBytes of the file's start, and
// only what was shipped: a file that shipped less is matched on that.
func TestFileRegistryFingerprintsAtMostItsLimit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	head := strings.Repeat("h", fingerprintBytes)
	writeFile(t, path, head+"tail\n")

	registry := newFileRegistry()
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	registry.retire(f)

	rewriteInPlace(t, path, head+"TAIL\n")
	if !registry.taken(path) {
		t.Errorf("a change past the first %d bytes made a shipped file look new", fingerprintBytes)
	}
	rewriteInPlace(t, path, "H"+head[1:]+"tail\n")
	if registry.taken(path) {
		t.Error("a change in the first bytes did not make a shipped inode look new")
	}
}

// Shipped files are remembered up to a bound, oldest forgotten first. A file
// forgotten while a glob still matches it replays if it is shifted to a new
// name, so the bound is generous and forgetting is logged - once, not per
// file.
func TestFileRegistryBoundsWhatItRemembers(t *testing.T) {
	if registryMaxShipped < 65536 {
		t.Errorf("registry remembers %d shipped files, want at least 65536", registryMaxShipped)
	}

	dir := t.TempDir()
	registry := newFileRegistry()
	registry.pattern = filepath.Join(dir, "app.log*")
	logs := recordLogs(t, registry.pattern)
	registry.maxShipped = 2
	owner := &tailer{}

	var paths []string
	for i := 0; i < 4; i++ {
		path := filepath.Join(dir, fmt.Sprintf("app.log.%d", i))
		writeFile(t, path, "content\n")
		paths = append(paths, path)
		f := registryFile(t, path)
		if err := registry.claim(owner, f); err != nil {
			t.Fatal(err)
		}
		registry.retire(f)
	}

	for _, path := range paths[:2] {
		if registry.taken(path) {
			t.Errorf("%s, among the oldest, is still remembered past the bound", filepath.Base(path))
		}
	}
	for _, path := range paths[2:] {
		if !registry.taken(path) {
			t.Errorf("%s forgotten within the bound", filepath.Base(path))
		}
	}
	if n := logs.count("Forgot a shipped file"); n != 1 {
		t.Errorf("forgetting two shipped files logged %d times, want once", n)
	}
}

func TestFileRegistryNilIsANoOp(t *testing.T) {
	var registry *fileRegistry
	path := filepath.Join(t.TempDir(), "x")
	writeFile(t, path, "")
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Errorf("nil registry refused a claim: %v", err)
	}
	registry.release(f)
	registry.retire(f)
	if registry.owns(f.file.Name()) || registry.taken(path) {
		t.Error("nil registry holds something")
	}
}

// logrotate shifting numbered files: app.log.1 becomes app.log.2 and app.log
// becomes app.log.1. The tailer that followed app.log.1 now finds, at its path,
// the file its sibling on app.log is draining. Opening it would read it again
// from the start, and ship every late write to it twice; it must leave it to
// the sibling and keep watching its path.
func TestTailerDoesNotOpenAFileASiblingHolds(t *testing.T) {
	dir := t.TempDir()
	path, path1, path2 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1"), filepath.Join(dir, "app.log.2")
	writeFile(t, path, "a-1\n")
	writeFile(t, path1, "older-1\n")

	registry := newFileRegistry()
	logs1 := recordLogs(t, path1)
	main := startRegisteredTailer(path, true, testPollInterval, time.Hour, registry)
	t.Cleanup(main.Stop)
	one := startRegisteredTailer(path1, true, testPollInterval, time.Hour, registry)
	t.Cleanup(one.Stop)
	expectLines(t, main, "a-1")
	expectLines(t, one, "older-1")

	lateWriter, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()

	if err := os.Rename(path1, path2); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "a2-1\n")
	logs1.waitFor(t, "File rotated", 1)
	logs1.waitFor(t, "File at path is already", 1)

	if _, err := lateWriter.WriteString("late\n"); err != nil {
		t.Fatal(err)
	}
	expectLinesUnordered(t, main, "a2-1", "late")
	expectNoLine(t, one, 10*testPollInterval)
}

// Once a rotated file's drain has ended it has shipped. A tailer that later
// finds it at its path - logrotate shifting it on, long after - must not read
// it again: it leaves it alone, keeps watching its path, and sends nothing.
func TestTailerDoesNotReopenAShippedFile(t *testing.T) {
	dir := t.TempDir()
	path, path1 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1")
	writeFile(t, path, "a-1\n")

	registry := newFileRegistry()
	main := startRegisteredTailer(path, true, testPollInterval, testShortDrainWindow, registry)
	t.Cleanup(main.Stop)
	old := expectLines(t, main, "a-1")[0].Source

	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	expectEnd(t, main, old)

	logs1 := recordLogs(t, path1)
	one := startRegisteredTailer(path1, true, testPollInterval, testDrainWindow, registry)
	t.Cleanup(one.Stop)
	logs1.waitFor(t, "File at path is already being read, or was shipped", 1)
	expectNoLine(t, one, 10*testPollInterval)
}

// shipViaDrain has a tailer of registry's group read path, holding "a-1\n",
// and retire it after rotation to path.1: it has shipped, at offset 4. It
// returns path.1.
func shipViaDrain(t *testing.T, registry *fileRegistry, path string) string {
	t.Helper()

	path1 := path + ".1"
	writeFile(t, path, "a-1\n")
	main := startRegisteredTailer(path, true, testPollInterval, testShortDrainWindow, registry)
	t.Cleanup(main.Stop)
	old := expectLines(t, main, "a-1")[0].Source
	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	expectEnd(t, main, old)

	return path1
}

// finishedLines starts a tailer of registry's group on path, finishes it at
// once and returns every line it delivered before closing.
func finishedLines(t *testing.T, registry *fileRegistry, path string) []string {
	t.Helper()

	tl := startRegisteredTailer(path, true, testPollInterval, testDrainWindow, registry)
	t.Cleanup(tl.Stop)
	tl.Finish()

	var got []string
	deadline := time.After(testLineTimeout)
	for {
		select {
		case line, ok := <-tl.Lines:
			if !ok {
				return got
			}
			if !line.End {
				got = append(got, line.Text)
			}
		case <-deadline:
			t.Fatalf("tailer on %s had not finished within %s; delivered %q", path, testLineTimeout, got)
		}
	}
}

// shippedCount reports how many files registry remembers as shipped.
func shippedCount(registry *fileRegistry) int {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	return len(registry.shipped)
}

// rewriteInPlace replaces path's content without changing its inode, and
// checks that it did not.
func rewriteInPlace(t *testing.T, path, body string) {
	t.Helper()
	before := statFile(t, path)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(body); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, statFile(t, path)) {
		t.Fatalf("rewriting %s in place changed its inode", path)
	}
}

// A shipped file's inode can come back holding different content: ext4
// recycles a deleted file's inode number for the next file created. APFS does
// not recycle inode numbers, so the test simulates reuse by rewriting the
// shipped file in place - same device and inode, new content. Larger or
// smaller than what was shipped, it is a new file and is read in full from the
// start; skipping its head as if it were the shipped file grown loses lines.
func TestTailerReadsAShippedInodeWithDifferentContentInFull(t *testing.T) {
	for _, test := range []struct {
		name string
		body string
		want []string
	}{
		{"larger", "zzzz\nyyyy\n", []string{"zzzz", "yyyy"}},
		{"smaller", "z\n", []string{"z"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			registry := newFileRegistry()
			path1 := shipViaDrain(t, registry, filepath.Join(t.TempDir(), "app.log"))
			rewriteInPlace(t, path1, test.body)

			if got := newGlobWatch(registry).newPaths([]string{path1}); len(got) != 1 {
				t.Errorf("glob watcher started %q on a recycled inode with new content, want [%s]", got, path1)
			}
			if got := finishedLines(t, registry, path1); strings.Join(got, ",") != strings.Join(test.want, ",") {
				t.Errorf("a sibling delivered %q from a recycled inode with new content, want %q", got, test.want)
			}
		})
	}
}

// A shipped file is never tailed again, even if it is written to after its
// drain ended: a sibling that finds it at its path - logrotate shifting it on
// - leaves it alone and keeps watching the path, in either read mode, and the
// glob watcher starts no tailer for it. Nothing in it ships twice; what is
// appended after the drain is not shipped at all (a documented limit).
func TestTailerDoesNotRetailAnAppendedShippedFile(t *testing.T) {
	for _, fromStart := range []bool{true, false} {
		t.Run(fmt.Sprintf("read_from_beginning=%v", fromStart), func(t *testing.T) {
			registry := newFileRegistry()
			path1 := shipViaDrain(t, registry, filepath.Join(t.TempDir(), "app.log"))

			logs1 := recordLogs(t, path1)
			sibling := startRegisteredTailer(path1, fromStart, testPollInterval, testDrainWindow, registry)
			t.Cleanup(sibling.Stop)
			waitForOpen(t, sibling)
			appendFile(t, path1, "a-2\n")

			expectNoLine(t, sibling, 10*testPollInterval)
			if got := newGlobWatch(registry).newPaths([]string{path1}); len(got) != 0 {
				t.Errorf("glob watcher started %q on a shipped file appended to, want nothing", got)
			}
			if n := logs1.count("Following file"); n != 0 {
				t.Errorf("sibling followed the shipped file (%d times), want it left alone", n)
			}
			sibling.Finish()
			expectClosed(t, sibling)
		})
	}
}

// A shipped file touched afterwards - its modification time changed, nothing
// written - is the same shipped file. A sibling does not open it, and the glob
// watcher skips it.
func TestTailerDoesNotRetailATouchedShippedFile(t *testing.T) {
	registry := newFileRegistry()
	path1 := shipViaDrain(t, registry, filepath.Join(t.TempDir(), "app.log"))
	later := time.Now().Add(time.Hour)
	if err := os.Chtimes(path1, later, later); err != nil {
		t.Fatal(err)
	}

	if got := newGlobWatch(registry).newPaths([]string{path1}); len(got) != 0 {
		t.Errorf("glob watcher started %q on a shipped file that was only touched, want nothing", got)
	}
	logs1 := recordLogs(t, path1)
	if got := finishedLines(t, registry, path1); len(got) != 0 {
		t.Errorf("a sibling delivered %q from a shipped file that was only touched, want nothing", got)
	}
	if n := logs1.count("Following file"); n != 0 {
		t.Errorf("sibling followed a shipped file that was only touched (%d times), want it left alone", n)
	}
}

// A file deleted while it was being read has no name a glob could find it by
// again, so it is not remembered as shipped - neither when its drain ends nor
// when its tailer exits holding it. Remembering it would only spend the bound,
// and could mistake a later file given its recycled inode for it.
func TestTailerDoesNotRecordADeletedFileAsShipped(t *testing.T) {
	t.Run("drain ended", func(t *testing.T) {
		dir := t.TempDir()
		path, path1 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1")
		writeFile(t, path, "a-1\n")
		registry := newFileRegistry()
		tl := startRegisteredTailer(path, true, testPollInterval, testShortDrainWindow, registry)
		t.Cleanup(tl.Stop)
		old := expectLines(t, tl, "a-1")[0].Source

		if err := os.Rename(path, path1); err != nil {
			t.Fatal(err)
		}
		writeFile(t, path, "")
		if err := os.Remove(path1); err != nil {
			t.Fatal(err)
		}
		expectEnd(t, tl, old)
		if n := shippedCount(registry); n != 0 {
			t.Errorf("registry remembers %d shipped files after the only retired one was deleted, want 0", n)
		}
	})

	t.Run("tailer exited", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "app.log")
		writeFile(t, path, "a-1\n")
		registry := newFileRegistry()
		logs := recordLogs(t, path)
		tl := startRegisteredTailer(path, true, testPollInterval, time.Hour, registry)
		t.Cleanup(tl.Stop)
		expectLines(t, tl, "a-1")

		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		logs.waitFor(t, "File rotated", 1)
		tl.Stop()
		if n := shippedCount(registry); n != 0 {
			t.Errorf("registry remembers %d shipped files after its tailer exited holding only a deleted one, want 0", n)
		}
	})
}

// When a glob's tailers finish at shutdown, one may exit before a sibling has
// made its last open. The file it held must not then look unclaimed: the
// sibling would read it from byte 0 and ship it twice. Here the sibling is not
// started until the owner has exited.
func TestTailerSiblingDoesNotReplayAFileItsOwnerClosed(t *testing.T) {
	dir := t.TempDir()
	path, path1 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1")
	writeFile(t, path, "a-1\n")

	registry := newFileRegistry()
	owner := startRegisteredTailer(path, true, testPollInterval, time.Hour, registry)
	t.Cleanup(owner.Stop)
	expectLines(t, owner, "a-1")
	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "b-1\n")
	expectLines(t, owner, "b-1")

	owner.Finish()
	expectClosed(t, owner)
	<-owner.done

	if got := finishedLines(t, registry, path1); len(got) != 0 {
		t.Errorf("sibling on app.log.1 delivered %q after its owner finished, want nothing", got)
	}
	if got := finishedLines(t, registry, path); len(got) != 0 {
		t.Errorf("sibling on app.log delivered %q after its owner finished, want nothing", got)
	}
}

// The glob watcher skips a matched path whose file a tailer of its group holds
// or has shipped - but only that file. A different file later at the same name
// is new, and gets a tailer.
func TestGlobWatchReconsidersASkippedPathWhenItsFileChanges(t *testing.T) {
	dir := t.TempDir()
	path, path1 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1")
	writeFile(t, path, "")

	registry := newFileRegistry()
	watch := newGlobWatch(registry)
	if got := watch.newPaths([]string{path}); len(got) != 1 || got[0] != path {
		t.Fatalf("first scan started %q, want [%s]", got, path)
	}
	tl := startRegisteredTailer(path, true, testPollInterval, time.Hour, registry)
	t.Cleanup(tl.Stop)
	waitForOpen(t, tl)

	logs := recordLogs(t, path)
	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	logs.waitFor(t, "Following file", 1)

	for i := 0; i < 2; i++ {
		if got := watch.newPaths([]string{path, path1}); len(got) != 0 {
			t.Fatalf("scan %d after the rotation started %q, want nothing: app.log.1 is being drained", i, got)
		}
	}

	// A genuinely new file at app.log.1.
	if err := os.Rename(path1, filepath.Join(dir, "elsewhere")); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path1, "new\n")
	if got := watch.newPaths([]string{path, path1}); len(got) != 1 || got[0] != path1 {
		t.Errorf("scan after a new file appeared at app.log.1 started %q, want [%s]", got, path1)
	}
}

// endlessRun is a reader producing one line that never ends: c, forever, no
// newline - until quit closes, when it reports EOF so the goroutine reading it
// can wind down at the end of the test.
type endlessRun struct {
	c    byte
	quit <-chan struct{}
}

func (r endlessRun) Read(p []byte) (int, error) {
	select {
	case <-r.quit:
		return 0, io.EOF
	default:
	}
	for i := range p {
		p[i] = r.c
	}

	return len(p), nil
}

// startDiscardingTailer starts a tailer, capped at 16 bytes, whose current file
// is path but whose reader is an endless newline-less run: after the first 16
// bytes ship truncated, everything is discarded, for as long as the test runs.
// The file at path is made sparse and huge so the run never looks like a
// truncation of it.
func startDiscardingTailer(t *testing.T, path string) *tailer {
	t.Helper()

	writeFile(t, path, "")
	if err := os.Truncate(path, 1<<40); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}

	quit := make(chan struct{})
	tl := newTailerState(path, true, testPollInterval, testDrainWindow, nil)
	tl.maxLine = 16
	tl.current = &followedFile{file: file, info: info, reader: bufio.NewReader(endlessRun{'x', quit}), lastRead: time.Now()}
	tl.nextSource = 1
	tl.start()
	t.Cleanup(func() {
		close(quit)
		tl.Stop()
	})

	expectRun(t, tl, 'x', 16, true)

	return tl
}

// Discarding the rest of an over-cap line is work like any other: a run of
// gigabytes with no newline must not hold the tailer in one read. Stop is
// answered promptly while it discards.
func TestTailerStopsPromptlyWhileDiscardingALongLine(t *testing.T) {
	tl := startDiscardingTailer(t, filepath.Join(t.TempDir(), "app.log"))

	stopped := make(chan struct{})
	go func() {
		tl.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(testLineTimeout):
		t.Fatalf("Stop did not return within %s while the tailer was discarding a long line", testLineTimeout)
	}
}

// ...and the path is still checked on schedule: a file rotated in while the
// old one is mid-discard is opened and read.
func TestTailerNoticesARotationWhileDiscardingALongLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	tl := startDiscardingTailer(t, path)

	if err := os.Rename(path, path+".1"); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "new\n")
	expectWhole(t, tl, "new")
}

// A skipped path is skipped only while the registry says its file is taken. The
// same inode is not the same verdict: an inode is recycled for new content (ext4
// does it routinely), and a held file can be let go without shipping. Each scan
// asks the registry again.
func TestGlobWatchAsksTheRegistryAgainForASkippedPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "content\n")

	registry := newFileRegistry()
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	watch := newGlobWatch(registry)
	if got := watch.newPaths([]string{path}); len(got) != 0 {
		t.Fatalf("scan started %q on a held file, want nothing", got)
	}

	registry.release(f)
	if got := watch.newPaths([]string{path}); len(got) != 1 || got[0] != path {
		t.Errorf("scan after the file was let go, unshipped, started %q, want [%s]", got, path)
	}
}

// An EOF reached while a finishing file had no target says nothing about the
// target taken later. Here stats for a target fail through the first pass of
// the finish; the file is read to EOF regardless; a line is appended while the
// tailer sleeps; and the next stat succeeds, its target covering that line.
// The old EOF must not count as reaching it: the line is read before Lines
// closes.
func TestTailerFinishReadsToATargetTakenAfterAnEOF(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "a\n")

	tl := newTailerState(path, true, testPollInterval, time.Hour, nil)
	statFailed, appended := false, false
	// Both hooks run on the tailer's goroutine.
	tl.fstat = func(f *os.File) (os.FileInfo, error) {
		if !appended {
			statFailed = true
			return nil, syscall.EIO
		}
		return f.Stat()
	}
	tl.asleep = func() {
		if statFailed && !appended {
			appended = true
			appendFile(t, path, "b\n")
		}
	}
	tl.start()
	t.Cleanup(tl.Stop)

	expectLines(t, tl, "a")
	tl.Finish()
	expectLines(t, tl, "b")
	expectClosed(t, tl)
}

// failingFingerprints makes registry's fingerprint reads fail with EIO while
// the returned flag is set. It must be called before any tailer of the group
// starts.
func failingFingerprints(registry *fileRegistry) *atomic.Bool {
	failing := new(atomic.Bool)
	registry.readAt = func(file *os.File, p []byte, off int64) (int, error) {
		if failing.Load() {
			return 0, syscall.EIO
		}
		return file.ReadAt(p, off)
	}
	return failing
}

// A shipped file whose start cannot be read right now - EIO, ESTALE - is not
// thereby a different file. Only a file now shorter than its fingerprint is.
// While the read fails the file stays taken, a claim on it is refused with an
// error (not claimed, and not errFileShipped either: nothing has been
// verified), and the record survives to match once reads work again.
func TestFileRegistryKeepsAShippedFileThroughAFingerprintReadError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "content\n")

	registry := newFileRegistry()
	failing := failingFingerprints(registry)
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	registry.retire(f)

	failing.Store(true)
	if !registry.taken(path) {
		t.Error("a shipped file whose start could not be read is not taken")
	}
	sibling := registryFile(t, path)
	if err := registry.claim(&tailer{}, sibling); err == nil || errors.Is(err, errFileShipped) {
		t.Errorf("claim on a shipped file whose start could not be read: %v, want a read error", err)
	}
	if registry.owns(path) {
		t.Error("a shipped file was claimed while its start could not be read")
	}
	if n := shippedCount(registry); n != 1 {
		t.Errorf("registry remembers %d shipped files after a failed read, want the record kept", n)
	}

	failing.Store(false)
	if err := registry.claim(&tailer{}, registryFile(t, path)); !errors.Is(err, errFileShipped) {
		t.Errorf("claim once reads work again: %v, want errFileShipped", err)
	}
}

// A file whose start cannot be read when it is retired cannot be remembered:
// that is logged rather than skipped silently.
func TestFileRegistryLogsAFileItCannotRemember(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, "content\n")

	registry := newFileRegistry()
	failing := failingFingerprints(registry)
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	logs := recordLogs(t, path)
	failing.Store(true)
	registry.retire(f)

	if n := logs.count("Couldn't read the start of a shipped file"); n != 1 {
		t.Errorf("retiring a file whose start could not be read logged %d warnings, want 1; logged %q", n, logs.messages)
	}
	if registry.owns(path) {
		t.Error("a retired file is still owned")
	}
}

// A sibling that finds a shipped file at its path while the file's start
// cannot be read neither follows it nor replays it from byte 0: the failure is
// an open error, logged once and retried every poll, and the glob watcher
// starts no tailer for it. Once reads work again the file is recognised as
// shipped.
func TestTailerDoesNotReplayAShippedFileThroughAFingerprintReadError(t *testing.T) {
	registry := newFileRegistry()
	failing := failingFingerprints(registry)
	path1 := shipViaDrain(t, registry, filepath.Join(t.TempDir(), "app.log"))

	failing.Store(true)
	logs1 := recordLogs(t, path1)
	sibling := startRegisteredTailer(path1, true, testPollInterval, testDrainWindow, registry)
	t.Cleanup(sibling.Stop)
	logs1.waitFor(t, "Couldn't open file to tail", 1)
	expectNoLine(t, sibling, 10*testPollInterval)
	if got := newGlobWatch(registry).newPaths([]string{path1}); len(got) != 0 {
		t.Errorf("glob watcher started %q on a shipped file whose start could not be read, want nothing", got)
	}
	if n := logs1.count("Couldn't open file to tail"); n != 1 {
		t.Errorf("fingerprint read error logged %d times, want once", n)
	}
	if n := shippedCount(registry); n != 1 {
		t.Errorf("registry remembers %d shipped files during the read error, want 1", n)
	}

	failing.Store(false)
	logs1.waitFor(t, "File at path is already being read, or was shipped", 1)
	expectNoLine(t, sibling, 5*testPollInterval)
	sibling.Finish()
	expectClosed(t, sibling)
	if n := logs1.count("Following file"); n != 0 {
		t.Errorf("sibling followed the shipped file (%d times), want it left alone", n)
	}
}

// fixedHeader is a header longer than fingerprintBytes, of the kind a log
// writes at the top of every new file - a banner, CSV headers, W3C #Fields -
// so a shipped file and a new file reusing its inode agree on everything the
// fingerprint covers.
var fixedHeader = "#Software: app 1.0\n#Fields: " + strings.Repeat("field ", fingerprintBytes/6) + "\n"

// A recycled inode whose new file starts with the same bytes as the shipped
// file - a fixed header - matches its fingerprint. It is still a new file if
// it is smaller than the shipped file was when retired: a shipped file only
// grows. Unchanged or appended to, the shipped file is still refused.
func TestFileRegistryTakesASmallerFileWithTheSameStartAsNew(t *testing.T) {
	path := filepath.Join(t.TempDir(), "app.log")
	writeFile(t, path, fixedHeader+"old-1\nold-2\nold-3\n")

	registry := newFileRegistry()
	f := registryFile(t, path)
	if err := registry.claim(&tailer{}, f); err != nil {
		t.Fatal(err)
	}
	registry.retire(f)

	if !registry.taken(path) {
		t.Error("a shipped file left unchanged is not taken")
	}
	appendFile(t, path, "old-4\n")
	if !registry.taken(path) {
		t.Error("a shipped file appended to is not taken")
	}

	rewriteInPlace(t, path, fixedHeader+"new-1\n")
	if registry.taken(path) {
		t.Error("a smaller file with the shipped file's header at its inode is taken")
	}
	if err := registry.claim(&tailer{}, registryFile(t, path)); err != nil {
		t.Errorf("claim on a smaller file with the shipped file's header: %v, want nil", err)
	}
	if n := shippedCount(registry); n != 0 {
		t.Errorf("registry still remembers %d shipped files after the inode was claimed for new content", n)
	}
}

// A filesystem recycles a freed inode number for the next file created, and a
// log that writes a fixed header starts the new file with the same bytes as the
// shipped one. APFS does not recycle inode numbers, so the test simulates
// reuse by truncating the shipped file and rewriting it in place - same device
// and inode, same header, less content. It is read in full. The shipped file
// itself, unchanged or appended to, is still not tailed again (what is
// appended is not shipped, a documented limit).
func TestTailerReadsARecycledInodeWithTheSameHeaderInFull(t *testing.T) {
	header := strings.Split(strings.TrimSuffix(fixedHeader, "\n"), "\n")
	dir := t.TempDir()
	path, path1 := filepath.Join(dir, "app.log"), filepath.Join(dir, "app.log.1")
	writeFile(t, path, fixedHeader+"old-1\nold-2\nold-3\n")

	registry := newFileRegistry()
	main := startRegisteredTailer(path, true, testPollInterval, testShortDrainWindow, registry)
	t.Cleanup(main.Stop)
	old := expectLines(t, main, append(header, "old-1", "old-2", "old-3")...)[0].Source
	if err := os.Rename(path, path1); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, "")
	expectEnd(t, main, old)

	if got := finishedLines(t, registry, path1); len(got) != 0 {
		t.Errorf("a sibling delivered %q from an unchanged shipped file, want nothing", got)
	}
	appendFile(t, path1, "old-4\n")
	if got := finishedLines(t, registry, path1); len(got) != 0 {
		t.Errorf("a sibling delivered %q from a shipped file appended to, want nothing", got)
	}

	rewriteInPlace(t, path1, fixedHeader+"new-1\n")
	if got := newGlobWatch(registry).newPaths([]string{path1}); len(got) != 1 {
		t.Errorf("glob watcher started %q on a recycled inode with the same header, want [%s]", got, path1)
	}
	want := append(header, "new-1")
	if got := finishedLines(t, registry, path1); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("a sibling delivered %q from a recycled inode with the same header, want %q", got, want)
	}
}
