package main

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A randomized stress test for the tailer. Each scenario drives a real tailer
// through a random sequence of the things log files go through - appends,
// bursts past a read batch, lines written in pieces, rename rotations,
// delete-and-recreate, writers still appending to a rotated file, copytruncate,
// idle gaps - while the consumer stalls at random, then calls Finish. Every line
// written must arrive exactly once, nothing else may arrive, and each file's
// lines must arrive in the order they were written.
//
// The single-scenario tests in tailer_test.go each pin one interleaving someone
// thought of. This one exists for the interleavings nobody thought of.
//
// Scenarios run from a seed that is logged; FLING_STRESS_SEED replays one, and
// FLING_STRESS_SCENARIOS runs more for a longer soak.
//
// What the writer may do is limited to what a polling tailer can promise to
// handle, so a failure is a bug rather than a documented limit:
//   - A rotation waits until the tailer has logged following the file the
//     previous one put at the path. A file renamed away before any polling
//     tailer has looked may never be seen; gating on the tailer's own signal
//     rather than on elapsed time keeps that out of the workload however
//     loaded the machine. The tailer still has to notice each rotation while
//     blocked on a stalled consumer - the consumer stalls regardless - but
//     the case of a rotation it has no time to notice before the next is
//     pinned deterministically by TestTailerKeepsEveryGenerationRotatedWhileBlocked
//     and TestTailerChecksThePathOnScheduleUnderASlowConsumer.
//   - A late write to a rotated file happens within stressLateWindow of the
//     rotation, well inside the drain window, as a lagging writer's would.
//   - A copytruncate happens only once every line written so far has arrived,
//     and writing resumes only once the tailer has logged the truncation.
//     Content truncated before it was read, or regrown past the read offset
//     before the shrink was seen, is lost to any polling tailer.

const (
	stressDefaultScenarios = 6
	stressPollInterval     = 5 * time.Millisecond
	stressDrainWindow      = 300 * time.Millisecond
	// stressLateWindow - how long after a rotation a lagging writer may still
	// write to the old file. Far inside stressDrainWindow.
	stressLateWindow = 50 * time.Millisecond
	// stressWaitTimeout bounds every wait on the tailer.
	stressWaitTimeout = 30 * time.Second
)

func TestTailerStress(t *testing.T) {
	seed := time.Now().UnixNano()
	if env := os.Getenv("FLING_STRESS_SEED"); env != "" {
		parsed, err := strconv.ParseInt(env, 10, 64)
		if err != nil {
			t.Fatalf("FLING_STRESS_SEED=%q is not an integer: %v", env, err)
		}
		seed = parsed
	}
	scenarios := stressDefaultScenarios
	if env := os.Getenv("FLING_STRESS_SCENARIOS"); env != "" {
		parsed, err := strconv.Atoi(env)
		if err != nil || parsed < 1 {
			t.Fatalf("FLING_STRESS_SCENARIOS=%q is not a positive integer", env)
		}
		scenarios = parsed
	}
	t.Logf("seed %d, %d scenarios (replay with FLING_STRESS_SEED=%d)", seed, scenarios, seed)

	for i := 0; i < scenarios; i++ {
		scenarioSeed := seed + int64(i)
		t.Run(fmt.Sprintf("scenario-%d", i), func(t *testing.T) {
			runStressScenario(t, scenarioSeed)
		})
		if t.Failed() {
			t.Fatalf("stopping after the first failing scenario; replay it with FLING_STRESS_SEED=%d FLING_STRESS_SCENARIOS=1",
				scenarioSeed)
		}
	}
}

// stressConsumer receives everything the tailer delivers, stalling now and then
// the way a backed-up output does.
type stressConsumer struct {
	mu       sync.Mutex
	received []string
	// deliveries - everything delivered, End markers included, in order.
	deliveries []tailLine
	done       chan struct{}
}

func startStressConsumer(tl *tailer, rng *rand.Rand) *stressConsumer {
	c := &stressConsumer{done: make(chan struct{})}
	go func() {
		defer close(c.done)
		for line := range tl.Lines {
			c.mu.Lock()
			c.deliveries = append(c.deliveries, *line)
			if !line.End {
				c.received = append(c.received, line.Text)
			}
			c.mu.Unlock()
			if line.End {
				continue
			}

			switch r := rng.Float64(); {
			case r < 0.0005:
				// Longer than the drain window: a rotated file with lines still
				// unread sits untouched past its quiet period, and must not be
				// retired for it.
				time.Sleep(stressDrainWindow + 100*time.Millisecond)
			case r < 0.002:
				time.Sleep(200 * time.Millisecond) // blocks the tailer through rotations
			case r < 0.02:
				time.Sleep(time.Duration(rng.Intn(30)) * time.Millisecond)
			}
		}
	}()

	return c
}

func (c *stressConsumer) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.received)
}

func (c *stressConsumer) lines() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.received...)
}

func (c *stressConsumer) all() []tailLine {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]tailLine(nil), c.deliveries...)
}

// stressWriter is the application writing the log, and the operator rotating
// it. Every line names its file generation and its place in that file, so the
// checker can tell order and identity apart.
type stressWriter struct {
	t       *testing.T
	rng     *rand.Rand
	path    string
	logs    *logRecorder
	tl      *tailer
	c       *stressConsumer
	ops     []string
	written []string

	gen       int
	seq       map[int]int
	current   *os.File
	rotations int
}

func (w *stressWriter) openCurrent() {
	w.t.Helper()
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		w.t.Fatalf("could not open %s: %v", w.path, err)
	}
	w.current = file
}

// write appends n lines of generation gen through file, now and then in two
// pieces with a pause between, so the tailer sees a partial line.
func (w *stressWriter) write(file *os.File, gen, n int) {
	w.t.Helper()
	for i := 0; i < n; i++ {
		text := fmt.Sprintf("g%d s%d", gen, w.seq[gen])
		w.seq[gen]++
		w.written = append(w.written, text)

		data := text + "\n"
		if w.rng.Float64() < 0.05 {
			cut := 1 + w.rng.Intn(len(data)-1)
			w.mustWrite(file, data[:cut])
			time.Sleep(time.Duration(w.rng.Intn(3*int(stressPollInterval))) + time.Millisecond)
			data = data[cut:]
		}
		w.mustWrite(file, data)
	}
}

func (w *stressWriter) mustWrite(file *os.File, data string) {
	w.t.Helper()
	if _, err := file.WriteString(data); err != nil {
		w.t.Fatalf("write to %s failed: %v", file.Name(), err)
	}
}

// rotate replaces the file at the path, by rename or by delete, and maybe keeps
// writing to the old one for a moment, as an application that has not reopened
// its log yet would.
func (w *stressWriter) rotate(byDelete bool) {
	w.t.Helper()
	old, oldGen := w.current, w.gen
	following := w.logs.count("Following file")

	if byDelete {
		if err := os.Remove(w.path); err != nil {
			w.t.Fatalf("could not delete %s: %v", w.path, err)
		}
	} else {
		w.rotations++
		rotated := fmt.Sprintf("%s.%d", w.path, w.rotations)
		if err := os.Rename(w.path, rotated); err != nil {
			w.t.Fatalf("could not rotate %s: %v", w.path, err)
		}
	}
	rotatedAt := time.Now()

	w.gen++
	w.openCurrent()

	if w.rng.Float64() < 0.5 {
		time.Sleep(time.Duration(w.rng.Int63n(int64(stressLateWindow / 2))))
		if time.Since(rotatedAt) < stressLateWindow {
			w.write(old, oldGen, 1+w.rng.Intn(5))
		}
	}
	old.Close()

	// The new file stays at the path until the tailer has followed it: see the
	// limits at the top of this file.
	w.logs.waitFor(w.t, "Following file", following+1)
}

// copyTruncate empties the file in place once everything written has arrived,
// and resumes once the tailer has noticed.
func (w *stressWriter) copyTruncate() {
	w.t.Helper()
	// Truncating an empty file changes nothing, so there would be no
	// truncation for the tailer to notice.
	if w.seq[w.gen] == 0 {
		w.write(w.current, w.gen, 1+w.rng.Intn(10))
	}
	w.waitForEverything("before copytruncate")

	truncations := w.logs.count("File truncated")
	if err := os.Truncate(w.path, 0); err != nil {
		w.t.Fatalf("could not truncate %s: %v", w.path, err)
	}
	w.logs.waitFor(w.t, "File truncated", truncations+1)

	// Truncation starts a new run of content in the same file; a new
	// generation keeps the order check per run.
	w.gen++
}

func (w *stressWriter) waitForEverything(when string) {
	w.t.Helper()
	deadline := time.Now().Add(stressWaitTimeout)
	for w.c.count() < len(w.written) {
		if time.Now().After(deadline) {
			w.t.Fatalf("%s: %d of %d lines arrived within %s\nops: %s",
				when, w.c.count(), len(w.written), stressWaitTimeout, strings.Join(w.ops, ", "))
		}
		time.Sleep(time.Millisecond)
	}
}

func runStressScenario(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	path := t.TempDir() + "/app.log"
	writeFile(t, path, "")

	logs := recordLogs(t, path)
	tl := startTailer(path, true, stressPollInterval, stressDrainWindow)
	t.Cleanup(tl.Stop)
	consumer := startStressConsumer(tl, rand.New(rand.NewSource(rng.Int63())))

	w := &stressWriter{t: t, rng: rng, path: path, logs: logs, tl: tl, c: consumer, seq: map[int]int{}}
	w.openCurrent()
	logs.waitFor(t, "Following file", 1)

	for op, ops := 0, 20+rng.Intn(40); op < ops; op++ {
		switch r := rng.Float64(); {
		case r < 0.40:
			n := 1 + rng.Intn(50)
			w.ops = append(w.ops, fmt.Sprintf("append %d", n))
			w.write(w.current, w.gen, n)
		case r < 0.48:
			n := tailReadBatch + rng.Intn(1500)
			w.ops = append(w.ops, fmt.Sprintf("burst %d", n))
			w.write(w.current, w.gen, n)
		case r < 0.66:
			w.ops = append(w.ops, "rename-rotate")
			w.rotate(false)
		case r < 0.74:
			w.ops = append(w.ops, "delete-recreate")
			w.rotate(true)
		case r < 0.80:
			w.ops = append(w.ops, "copytruncate")
			w.copyTruncate()
		default:
			d := time.Duration(rng.Intn(30)) * time.Millisecond
			w.ops = append(w.ops, fmt.Sprintf("idle %s", d))
			time.Sleep(d)
		}
	}
	w.current.Close()

	// Everything is written; Finish must deliver all of it and then close.
	tl.Finish()
	select {
	case <-consumer.done:
	case <-time.After(stressWaitTimeout):
		t.Fatalf("Lines still open %s after Finish, with %d of %d lines received\nops: %s",
			stressWaitTimeout, consumer.count(), len(w.written), strings.Join(w.ops, ", "))
	}

	checkStressDelivery(t, w.written, consumer.lines(), w.ops)
	checkStressSources(t, consumer.all(), w.ops)
}

// checkStressSources: what a multiline consumer relies on. Each generation - a
// file, or a file's content between truncations - arrives under one Source,
// distinct from every other generation's; and nothing arrives for a Source
// after its End, which is delivered at most once.
func checkStressSources(t *testing.T, deliveries []tailLine, ops []string) {
	t.Helper()

	genSource := map[int]int{}
	sourceGen := map[int]int{}
	ended := map[int]bool{}
	var problems []string
	for _, line := range deliveries {
		if ended[line.Source] {
			problems = append(problems, fmt.Sprintf("%+v after End of Source %d", line, line.Source))
			continue
		}
		if line.End {
			ended[line.Source] = true
			continue
		}
		var gen, seq int
		if _, err := fmt.Sscanf(line.Text, "g%d s%d", &gen, &seq); err != nil {
			continue // reported by checkStressDelivery
		}
		if source, ok := genSource[gen]; ok && source != line.Source {
			problems = append(problems, fmt.Sprintf("generation %d under Sources %d and %d", gen, source, line.Source))
		}
		genSource[gen] = line.Source
		if other, ok := sourceGen[line.Source]; ok && other != gen {
			problems = append(problems, fmt.Sprintf("Source %d carries generations %d and %d", line.Source, other, gen))
		}
		sourceGen[line.Source] = gen
	}

	if len(problems) > 0 {
		t.Errorf("%d Source problems, first: %q\nops: %s", len(problems), firstN(problems, 5), strings.Join(ops, ", "))
	}
}

// checkStressDelivery: every written line exactly once, nothing unwritten, and
// within each generation, lines in the order they were written.
func checkStressDelivery(t *testing.T, written, received, ops []string) {
	t.Helper()

	want := make(map[string]bool, len(written))
	for _, text := range written {
		want[text] = true
	}

	seen := make(map[string]int, len(received))
	var unexpected, outOfOrder []string
	lastSeq := map[int]int{}
	for _, text := range received {
		seen[text]++
		if !want[text] {
			unexpected = append(unexpected, text)
			continue
		}
		var gen, seq int
		if _, err := fmt.Sscanf(text, "g%d s%d", &gen, &seq); err != nil {
			unexpected = append(unexpected, text)
			continue
		}
		if last, ok := lastSeq[gen]; ok && seq <= last {
			outOfOrder = append(outOfOrder, fmt.Sprintf("%q after s%d", text, last))
		}
		lastSeq[gen] = seq
	}

	var missing, duplicated []string
	for _, text := range written {
		switch seen[text] {
		case 0:
			missing = append(missing, text)
		case 1:
		default:
			duplicated = append(duplicated, fmt.Sprintf("%s (x%d)", text, seen[text]))
		}
	}

	if len(missing)+len(duplicated)+len(unexpected)+len(outOfOrder) > 0 {
		t.Errorf("wrote %d lines, received %d: %d missing, %d duplicated, %d unexpected, %d out of order\n"+
			"first missing: %q\nfirst duplicated: %q\nfirst unexpected: %q\nfirst out of order: %q\nops: %s",
			len(written), len(received), len(missing), len(duplicated), len(unexpected), len(outOfOrder),
			firstN(missing, 5), firstN(duplicated, 5), firstN(unexpected, 5), firstN(outOfOrder, 5),
			strings.Join(ops, ", "))
	}
}
