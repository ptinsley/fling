package main

import (
	"bufio"
	"container/list"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"sync"
	"syscall"
	"time"

	log "github.com/sirupsen/logrus"
)

// A file tailer that follows a path across rotation without losing lines.
//
// It replaces github.com/hpcloud/tail, which stalled for good when a file was
// renamed while its reader was busy: the watcher sent the rename on an
// unbuffered channel, dropped it when nobody was listening, and exited. Here
// there is no watcher. One goroutine reads, sleeps when everything is at EOF,
// and checks the path itself - every poll interval, including while it is
// blocked handing a line to the consumer - so each file rotated in is opened
// while it is still at the path, however long the consumer takes.
//
// A rotated file is not abandoned. It moves to a draining list and is read
// alongside the new file until it has been at EOF and quiet for drainWindow.
// Writers that have not reopened yet keep appending to it, sometimes for
// minutes: fling's own rotations rename the file, and an application that only
// reopens its logs when it restarts writes to the renamed file until then. Those lines exist nowhere else.
//
// Lines from different files interleave, so each carries the Source it came
// from, and a file's last delivery is an End marker. A consumer assembling
// multi-line records keeps one assembler per Source and retires it on End. A
// copytruncate ends the old content the same way: End for its Source, and what
// is written afterwards arrives under a new one.

const (
	// tailPollInterval - how long the tailer sleeps once every file is at EOF
	// before reading again and checking the path for rotation or truncation.
	tailPollInterval = 250 * time.Millisecond
	// tailDrainWindow - how long a rotated file must sit quiet at EOF before
	// the tailer stops reading it.
	tailDrainWindow = 5 * time.Minute
	// tailReadBatch - the most lines read from one file before moving to the
	// next, so a busy file cannot starve the others or delay rotation checks.
	// Each reader buffer of an over-cap line's discarded rest counts as one.
	tailReadBatch = 500
	// tailMaxLine - the default line cap: the most of one line delivered, and
	// so the most of it ever held in memory. A longer line arrives once, as its
	// first tailMaxLine bytes marked Truncated, and the rest of it up to its
	// newline is read and discarded. Splitting it into several lines instead
	// would hand on pieces that are each wrong - a JSON event cut in two is two
	// events no parser accepts - and multiply one runaway line into many
	// events.
	//
	// 960 KiB leaves 64 KiB under NATS's default 1 MiB max_payload for the JSON
	// envelope and escaping. It is a bound on memory and on the obvious case,
	// not a guarantee: outputs still check the encoded size themselves. An
	// input can set its own cap through newTailer.
	tailMaxLine = 960 << 10
	// tailKeepBuffer - a line buffer grown past this by a long line is released
	// once the line is delivered, rather than kept for the life of the file.
	tailKeepBuffer = 64 << 10
)

// tailLine - one delivery from the tailer. Either a complete line, without its
// newline, or with End set and no Text, the last delivery for that Source.
type tailLine struct {
	Text   string
	Time   time.Time
	Source int
	End    bool
	// Truncated - the line was longer than the cap, and Text is only its
	// start; the rest was discarded.
	Truncated bool
}

// followedFile - one open file and the read state that belongs to it.
type followedFile struct {
	source  int
	file    *os.File
	info    os.FileInfo
	reader  *bufio.Reader
	partial []byte
	// discarding - the line being read outgrew the cap and its start has been
	// sent; everything up to its newline is dropped as it is read.
	discarding bool
	// lastRead - when bytes last came from this file; drives the drain window.
	lastRead time.Time
	// consumed - the file offset reading has reached: every byte taken out of
	// reader, partial line included. The handle's own offset runs ahead of it
	// by whatever reader has buffered.
	consumed int64
	// readErr - the outstanding read error, if any. Such a file may hold lines
	// not yet read, so it is not at EOF.
	readErr string
	// atEOF - the last read reached EOF.
	atEOF bool
	// target - once finishing, the offset this file must be read to: its size
	// when the finish began, or when it was discovered during the finish.
	// hasTarget - target has been taken; until then the file is not done.
	target    int64
	hasTarget bool
	// statErr - the last error reported statting the open descriptor.
	statErr string
}

// finished reports whether a finishing tailer is done with f: read to its
// target, finishing any line that crosses it, or to EOF if the file has shrunk
// since. A file with no target yet, or failing to read, is not done, whatever
// its offset says. atEOF only counts from a read made since the target was
// taken: takeTarget clears it.
//
// A line crossing the target cannot hold this off for long: one that keeps
// growing reaches the cap, its start ships as Truncated, and the rest is
// discarded with nothing left in partial.
func (f *followedFile) finished() bool {
	if f.readErr != "" || !f.hasTarget {
		return false
	}

	return f.atEOF || (f.consumed >= f.target && len(f.partial) == 0)
}

// readResult - why read stopped.
type readResult int

const (
	// readBatchFull - tailReadBatch lines were sent and there may be more.
	readBatchFull readResult = iota
	// readAtEOF - everything written so far has been read.
	readAtEOF
	// readFailed - a read failed; what follows is unknown until one succeeds.
	readFailed
	// readDone - finishing, and the file has been read to its target. There
	// may be more buffered, written after the finish began.
	readDone
)

// tailer - follows one path. Lines is unbuffered and is closed only after Stop,
// or once Finish has delivered what it set out to.
type tailer struct {
	Lines chan *tailLine

	path         string
	fromStart    bool
	pollInterval time.Duration
	drainWindow  time.Duration
	// maxLine - the line cap, tailMaxLine but for tests that need a small one.
	maxLine int

	stop       chan struct{}
	finish     chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	finishOnce sync.Once

	// registry - where this tailer records the files it holds open, so a glob
	// watcher sharing it can tell a rotated name from a new file. May be nil.
	registry *fileRegistry

	// firstOpenAttempted - closed once the first attempt to open the path has
	// completed, whether or not it succeeded. Only tests wait on it.
	firstOpenAttempted chan struct{}
	// asleep - if set, called each time the tailer goes to sleep with every
	// file at EOF. Only tests set it, before start.
	asleep func()
	// fstat - if set, used in place of File.Stat to take a finishing file's
	// target. Only tests set it, before start, to make a stat fail.
	fstat func(*os.File) (os.FileInfo, error)

	// Owned by the run goroutine.
	current    *followedFile
	draining   []*followedFile
	nextSource int
	// skipExisting - the next successful open seeks to the end. True in tail
	// mode until an open succeeds or finds no file: only content that existed
	// at startup is skipped, so it must survive an open that failed for some
	// other reason, and must not outlive a path that did not exist.
	skipExisting bool
	attempted    bool
	// openErr, statErr - the last error reported for each, so a lasting
	// problem is logged when it starts rather than on every poll.
	openErr string
	statErr string
	// openFailed - the last attempt to open the path failed for a reason
	// other than there being nothing there.
	openFailed bool
	// finishStarted - Finish has been seen. From here the tailer works toward
	// closing Lines rather than following the path.
	finishStarted bool
	// reconciled - finishing, and the path has been checked: a file rotated in
	// is open, so the set of files is fixed but for truncation. Until then it
	// is retried on every pass.
	reconciled bool
	// changed - a file was rotated in or truncated since the main loop last
	// looked, so it should read again rather than sleep.
	changed bool
	// nextCheck - when the path is next due a look for rotation. One schedule
	// for the whole tailer, honoured by the main loop and by every send.
	nextCheck time.Time
}

// newTailer starts following path. With fromStart false the first open seeks to
// the end, so content present when fling started is skipped; every later open -
// a rotated-in file, or a path that did not exist yet - reads from the start,
// since all of that content is new.
//
// maxLine is the line cap; zero or less means tailMaxLine.
func newTailer(path string, fromStart bool, maxLine int, registry *fileRegistry) *tailer {
	drain := tailDrainWindow
	// Test-only: the end-to-end glob tests need a rotated file's drain to end
	// within the test, not after five minutes. Not a supported setting, and
	// read only when set.
	if env := os.Getenv("FLING_TEST_TAIL_DRAIN_WINDOW"); env != "" {
		if d, err := time.ParseDuration(env); err == nil && d > 0 {
			drain = d
		}
	}
	t := newTailerState(path, fromStart, tailPollInterval, drain, registry)
	if maxLine > 0 {
		t.maxLine = maxLine
	}
	t.start()

	return t
}

func startTailer(path string, fromStart bool, pollInterval, drainWindow time.Duration) *tailer {
	return startRegisteredTailer(path, fromStart, pollInterval, drainWindow, nil)
}

func startRegisteredTailer(path string, fromStart bool, pollInterval, drainWindow time.Duration, registry *fileRegistry) *tailer {
	t := newTailerState(path, fromStart, pollInterval, drainWindow, registry)
	t.start()

	return t
}

// newTailerState builds a tailer without starting it, so a test can adjust it
// first; start begins following.
func newTailerState(path string, fromStart bool, pollInterval, drainWindow time.Duration, registry *fileRegistry) *tailer {
	return &tailer{
		registry:     registry,
		Lines:        make(chan *tailLine),
		path:         path,
		fromStart:    fromStart,
		pollInterval: pollInterval,
		drainWindow:  drainWindow,
		stop:         make(chan struct{}),
		finish:       make(chan struct{}),
		done:         make(chan struct{}),

		maxLine:            tailMaxLine,
		firstOpenAttempted: make(chan struct{}),
		skipExisting:       !fromStart,
	}
}

func (t *tailer) start() {
	go t.run()
}

// Stop ends the tailer and waits for it to exit. A line the consumer has not
// received yet is abandoned rather than blocking the exit, and Lines is closed.
func (t *tailer) Stop() {
	t.stopOnce.Do(func() { close(t.stop) })
	<-t.done
}

// Finish asks the tailer to deliver everything already written - on the current
// file and on every rotated file still draining, unterminated final lines
// included - and then close Lines. It does not wait; the consumer keeps
// receiving until Lines closes. Used on shutdown, where every line written
// before the signal should ship.
//
// The path is checked first, so a file rotated in or truncated just before the
// signal is not missed. Each file is then read to its size at that moment, not
// to EOF: a file written continuously never reaches EOF, and Finish would never
// complete.
func (t *tailer) Finish() {
	t.finishOnce.Do(func() { close(t.finish) })
}

func (t *tailer) stopped() bool {
	select {
	case <-t.stop:
		return true
	default:
		return false
	}
}

func (t *tailer) finishing() bool {
	select {
	case <-t.finish:
		return true
	default:
		return false
	}
}

func (t *tailer) run() {
	defer close(t.done)
	defer close(t.Lines)
	defer t.closeAll()

	for {
		// A pass that only read - discarding the rest of a long line, say -
		// never reaches a send or a sleep, where Stop is otherwise seen.
		if t.stopped() {
			return
		}
		if !t.finishStarted && t.finishing() {
			t.beginFinish()
		}
		if t.finishStarted {
			t.advanceFinish()
		} else if t.current == nil {
			t.openCurrent()
		}

		// idle - no file has more to read right now, so sleep before the next
		// pass.
		idle := true

		if t.current != nil {
			res, ok := t.read(t.current)
			if !ok {
				return
			}
			idle = idle && res != readBatchFull
		}

		// Any send can rotate files into the list or re-adopt one out of it
		// (see send), so walk a copy and change the list itself only by
		// identity.
		for _, f := range slices.Clone(t.draining) {
			if f == t.current {
				continue // re-adopted, and read as current
			}
			res, ok := t.read(f)
			if !ok {
				return
			}
			idle = idle && res != readBatchFull

			if f != t.current && res == readAtEOF && time.Since(f.lastRead) >= t.drainWindow {
				t.removeDraining(f)
				log.WithFields(log.Fields{"path": t.path}).Info("Finished draining rotated file")
				if !t.retire(f, true) {
					return
				}
			}
		}

		if t.current != nil {
			if !t.checkCurrent() {
				return
			}
		}
		if t.changed {
			// A file rotated in or truncated during this pass - here, while
			// blocked in a send, or reconciling a finish - has content to
			// read now. Waiting a poll for it would only delay it, and while
			// finishing, delay the exit.
			t.changed = false
			idle = false
		}

		if t.finishStarted && t.allFinished() {
			t.flushPartials()

			return
		}
		if idle {
			if !t.sleep() {
				return
			}
		}
	}
}

// beginFinish starts the finish once Finish has been seen. Whatever was learned
// about EOF before now is forgotten - each file's state is decided again on
// its next read - and the path is reconciled and targets taken straight away.
func (t *tailer) beginFinish() {
	t.finishStarted = true
	for _, f := range t.files() {
		f.atEOF = false
	}
	t.advanceFinish()
}

// advanceFinish does whatever setting up of the finish is still outstanding.
// First the path is reconciled: a rotation since it was last checked moves the
// current file to draining and opens the new one, and a missing current file
// gets another try. Then each file without a target gets one.
//
// Either can fail - the file rotated in cannot be opened yet, a descriptor
// cannot be statted - and is then retried on every pass rather than given up
// on, since the work it stands for is not done. Shutdown's own deadline bounds
// how long that goes on.
func (t *tailer) advanceFinish() {
	if !t.reconciled {
		if t.current != nil {
			t.checkRotation()
		} else {
			t.openCurrent()
		}
		// A path check that failed (statErr) has not shown the current file
		// is still the one at the path: a rotation could be hiding behind it.
		t.reconciled = t.statErr == "" && (t.current != nil || !t.openFailed)
	}

	for _, f := range t.files() {
		if !f.hasTarget {
			t.takeTarget(f)
		}
	}
}

// takeTarget sets f's target to its size now, or to what has been taken into
// its buffer if that is more - a truncated file's buffered lines still count.
// If the descriptor cannot be statted, f is left without a target to try again.
func (t *tailer) takeTarget(f *followedFile) {
	stat := (*os.File).Stat
	if t.fstat != nil {
		stat = t.fstat
	}
	info, err := stat(f.file)
	if err != nil {
		if msg := err.Error(); msg != f.statErr {
			f.statErr = msg
			log.WithFields(log.Fields{"path": t.path, "error": err}).Warn("Couldn't stat tailed file to finish it, retrying")
		}
		f.hasTarget = false

		return
	}
	f.statErr = ""

	f.target = max(f.consumed+int64(f.reader.Buffered()), info.Size())
	f.hasTarget = true
	// An EOF from before the target says nothing about reaching it: bytes
	// may have arrived between that read and this stat, and the target
	// covers them. Only a read from here on can show the file shrank short
	// of it.
	f.atEOF = false
}

// doneWith reports whether f needs no more reading: only ever once finishing.
func (t *tailer) doneWith(f *followedFile) bool {
	return t.finishStarted && f.finished()
}

func (t *tailer) allFinished() bool {
	if !t.reconciled {
		return false
	}
	for _, f := range t.files() {
		if !f.finished() {
			return false
		}
	}

	return true
}

// files is the current file, if any, then every file still draining.
func (t *tailer) files() []*followedFile {
	files := slices.Clone(t.draining)
	if t.current != nil {
		files = append([]*followedFile{t.current}, files...)
	}

	return files
}

// removeDraining takes f off the draining list, leaving no reference to it in
// the list's spare capacity.
func (t *tailer) removeDraining(f *followedFile) {
	i := slices.Index(t.draining, f)
	if i < 0 {
		return
	}
	last := len(t.draining) - 1
	copy(t.draining[i:], t.draining[i+1:])
	t.draining[last] = nil
	t.draining = t.draining[:last]
}

// openCurrent tries to open the path as the current file, logging a failure
// other than the file not existing yet when it first occurs.
func (t *tailer) openCurrent() {
	err := t.open()
	if !t.attempted {
		t.attempted = true
		close(t.firstOpenAttempted)
	}

	t.openFailed = false
	switch {
	case err == nil:
		t.skipExisting = false
		t.openErr = ""
	case errors.Is(err, os.ErrNotExist):
		// Whatever appears at the path later was written since startup, and
		// seeking past it would lose it.
		t.skipExisting = false
		t.openErr = ""
	case errors.Is(err, errFileTaken), errors.Is(err, errFileShipped):
		// Another tailer of the group has this file, or has shipped it: after
		// logrotate shifts app.log to app.log.1, the tailer on app.log.1 finds
		// the file its sibling is draining, and on a later shift one whose
		// drain has ended. Nothing is wrong and nothing is pending here; keep
		// watching the path for a file of its own, all of which will have been
		// written since startup. The open is tried again every poll, so a
		// different file there - or this inode holding different content - is
		// picked up.
		t.skipExisting = false
		if msg := err.Error(); msg != t.openErr {
			t.openErr = msg
			log.WithFields(log.Fields{"path": t.path}).Info("File at path is already being read, or was shipped, under another name; waiting for a new file there")
		}
	case errors.Is(err, errNotRegular):
		// A named pipe, a device, a socket: never input, so nothing is pending
		// here and a finish need not wait for it. A regular file that replaces
		// it later was written since startup.
		t.skipExisting = false
		if msg := err.Error(); msg != t.openErr {
			t.openErr = msg
			log.WithFields(log.Fields{"path": t.path, "error": err}).Warn("Path is not a regular file; not tailing it, waiting for a regular file there")
		}
	default:
		t.openFailed = true
		if msg := err.Error(); msg != t.openErr {
			t.openErr = msg
			log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Couldn't open file to tail")
		}
	}
}

// errNotRegular - the path is something other than a regular file: a named
// pipe, a device, a socket. None of them can be followed like a log.
var errNotRegular = errors.New("not a regular file")

// openRegular opens path for reading and refuses anything but a regular file.
//
// The path is statted first and anything else is refused without being
// opened. Opening a named pipe is not harmless even when it does not block: it
// completes the open of a writer waiting for a reader, and closing it again
// leaves that writer with no reader, so its next write fails with EPIPE or
// kills it with SIGPIPE.
//
// Something else can be swapped in between the stat and the open, so the open
// still does not block - a plain open of a named pipe with no writer would,
// where the tailer cannot see Stop - and the type is checked again on what was
// opened.
//
// That leaves a window, not a guarantee: a named pipe swapped in between the
// stat and the O_NONBLOCK open is still opened, which can complete a waiting
// writer's open and then leave it with no reader. What the stat-first check
// removes is the standing case - a pipe that simply sits at the path is never
// opened, however many polls see it.
func openRegular(path string) (*os.File, os.FileInfo, error) {
	if info, err := os.Stat(path); err != nil {
		return nil, nil, err
	} else if !info.Mode().IsRegular() {
		return nil, nil, fmt.Errorf("%s: %w (%s)", path, errNotRegular, info.Mode().Type())
	}

	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()

		return nil, nil, err
	}
	if !info.Mode().IsRegular() {
		file.Close()

		return nil, nil, fmt.Errorf("%s: %w (%s)", path, errNotRegular, info.Mode().Type())
	}

	// Reads from a regular file never block, so O_NONBLOCK changes nothing
	// for them today; clear it anyway rather than leave a flag nothing
	// relies on to surprise whatever reads this handle later.
	if raw, err := file.SyscallConn(); err == nil {
		raw.Control(func(fd uintptr) { syscall.SetNonblock(int(fd), false) })
	}

	return file, info, nil
}

func (t *tailer) open() error {
	file, info, err := openRegular(t.path)
	if err != nil {
		return err
	}

	// A file moved away and then restored is one still draining. Pick it back
	// up where it was rather than reading it again under a new Source.
	for _, f := range t.draining {
		if os.SameFile(f.info, info) {
			file.Close()
			t.removeDraining(f)
			t.current = f
			log.WithFields(log.Fields{"path": t.path}).Info("Following file")

			return nil
		}
	}

	f := &followedFile{
		source:   t.nextSource,
		file:     file,
		info:     info,
		reader:   bufio.NewReader(file),
		lastRead: time.Now(),
	}
	// Claimed by what was opened, not by what the path said a moment ago, and
	// atomically: a sibling holding this file keeps it, and one the group has
	// shipped is never tailed again. Reading either here would ship it twice.
	if err := t.registry.claim(t, f); err != nil {
		file.Close()

		return err
	}

	if t.skipExisting {
		if f.consumed, err = file.Seek(0, io.SeekEnd); err != nil {
			t.registry.release(f)
			file.Close()

			return err
		}
	}

	t.current = f
	t.nextSource++
	log.WithFields(log.Fields{"path": t.path}).Info("Following file")

	return nil
}

// checkCurrent compares the current file with what is at the path now. A
// rotated file moves to the draining list and the new one is opened; a
// truncated one is read again from the start. Truncation is only looked for
// with nothing buffered that a rewind would discard - finishing included, where
// a file read to its old size would otherwise look done. Once finishing,
// rotation is settled by advanceFinish. It returns false once stopped.
func (t *tailer) checkCurrent() bool {
	t.nextCheck = time.Now().Add(t.pollInterval)
	if !t.finishStarted && t.checkRotation() {
		return true
	}

	f := t.current
	if f.reader.Buffered() > 0 {
		return true
	}

	// A file is never smaller than what has been read from it - unless it was
	// truncated in place (copytruncate).
	info, err := f.file.Stat()
	if err != nil || info.Size() >= f.consumed {
		return true
	}

	return t.restartTruncated(f)
}

// checkRotation looks at the path. If the current file is no longer there it
// moves to the draining list and whatever is there now is opened straight away:
// while the consumer is blocked this may be the only look the tailer gets
// before that file is rotated away too. It reports whether that happened.
func (t *tailer) checkRotation() bool {
	f := t.current

	current, err := os.Stat(t.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		// Unreadable is not gone: a permission change or a stale handle says
		// nothing about rotation, and treating it as one would read the same
		// file again from the start once the path came back.
		if msg := err.Error(); msg != t.statErr {
			t.statErr = msg
			log.WithFields(log.Fields{"path": t.path, "error": err}).Warn("Couldn't check tailed path for rotation, keeping the current file")
		}

		return false
	}
	t.statErr = ""

	if err == nil && os.SameFile(f.info, current) {
		return false
	}

	// Renamed away or deleted: nothing more reaches this file through the
	// path, but writers holding it open may still append.
	log.WithFields(log.Fields{"path": t.path}).Info("File rotated, draining the old file while following the new one")
	f.lastRead = time.Now()
	t.draining = append(t.draining, f)
	t.changed = true
	t.current = nil
	t.openCurrent()

	return true
}

// restartTruncated reads a truncated file again from the start. What was there
// before has ended: its unterminated tail ships and its End follows, and the
// new content gets a Source of its own, so a record from before cannot absorb
// lines from after. It returns false once stopped.
func (t *tailer) restartTruncated(f *followedFile) bool {
	log.WithFields(log.Fields{"path": t.path}).Info("File truncated, reading from the start")
	t.changed = true

	if _, err := f.file.Seek(0, io.SeekStart); err != nil {
		// Can't rewind this handle: end it, and reopen the path from the start.
		log.WithFields(log.Fields{"path": t.path, "error": err}).Warn("Couldn't rewind truncated file, reopening it")
		t.current = nil
		// Finishing or not, the path needs opening again.
		t.reconciled = false

		return t.retire(f, false)
	}

	oldSource := f.source
	text, hasPartial := f.takePartial()
	f.reader.Reset(f.file)
	f.consumed = 0
	f.discarding = false
	f.readErr = ""
	f.atEOF = false
	f.lastRead = time.Now()
	f.source = t.nextSource
	t.nextSource++
	if t.finishStarted {
		// New content found while finishing: read what is there now.
		t.takeTarget(f)
	}

	if hasPartial && !t.send(&tailLine{Text: text, Time: time.Now(), Source: oldSource}) {
		return false
	}

	return t.send(&tailLine{Time: time.Now(), Source: oldSource, End: true})
}

// read sends up to tailReadBatch lines from f. An unterminated tail is held
// back until its newline arrives, so a line caught mid-write is never split in
// two - unless it outgrows the line cap, when its start ships marked Truncated
// and the rest is discarded. It reports why it stopped, and false for ok once
// stopped.
func (t *tailer) read(f *followedFile) (res readResult, ok bool) {
	if t.doneWith(f) {
		return readDone, true
	}
	f.atEOF = false

	for sent := 0; sent < tailReadBatch; {
		// A line boundary is a safe point to take up a finish: its snapshot
		// should be of the moment it was asked for, not up to a batch later.
		if !t.finishStarted && t.finishing() {
			t.beginFinish()
		}
		if t.doneWith(f) {
			return readDone, true
		}

		// ReadSlice rather than ReadBytes: ReadBytes gathers a whole line before
		// returning, however long it is.
		chunk, err := f.reader.ReadSlice('\n')
		complete := err == nil
		if f.readErr != "" && (complete || errors.Is(err, bufio.ErrBufferFull) || errors.Is(err, io.EOF)) {
			// Any read that succeeds ends the failure, not only one reaching
			// EOF: a busy file may not reach EOF for a long time.
			f.readErr = ""
			log.WithFields(log.Fields{"path": t.path}).Info("Reading tailed file again")
		}
		if len(chunk) > 0 {
			f.lastRead = time.Now()
			f.consumed += int64(len(chunk))
			if f.discarding {
				// The rest of a truncated line: dropped unbuffered, until its
				// newline ends it. EOF or an error is still handled below.
				//
				// Each chunk dropped counts toward the batch as a line would:
				// a run of gigabytes with no newline is work, and must not hold
				// this read - and with it Stop, the rotation schedule and every
				// other file - until it ends. A batch is then at most
				// tailReadBatch reader buffers, a few MiB.
				f.discarding = !complete
				if complete || errors.Is(err, bufio.ErrBufferFull) {
					sent++
					continue
				}
			} else {
				f.partial = append(f.partial, chunk...)
			}
		}

		length := len(f.partial)
		if complete {
			length-- // the newline is not part of the line
		}
		if length > t.maxLine {
			text := string(f.partial[:t.maxLine])
			f.resetPartial()
			f.discarding = !complete
			if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source, Truncated: true}) {
				return 0, false
			}
			sent++

			// Read again even if this read hit EOF: the send may have blocked
			// for any length of time, and an EOF from before it says nothing
			// about now. A draining file judged at EOF on it could be retired
			// with a late write unread.
			continue
		}

		switch {
		case complete:
			text := string(f.partial[:len(f.partial)-1])
			f.resetPartial()
			if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
				return 0, false
			}
			sent++
		case errors.Is(err, bufio.ErrBufferFull):
			// Mid-line with reader's buffer full; the line continues.
		case errors.Is(err, io.EOF):
			// Nothing was sent since this read, so the EOF is current.
			f.atEOF = true

			return readAtEOF, true
		default:
			if msg := err.Error(); msg != f.readErr {
				f.readErr = msg
				log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Error reading tailed file")
			}

			return readFailed, true
		}
	}

	return readBatchFull, true
}

// takePartial returns f's unterminated line, if any, and clears it.
func (f *followedFile) takePartial() (string, bool) {
	if len(f.partial) == 0 {
		return "", false
	}
	text := string(f.partial)
	f.resetPartial()

	return text, true
}

// resetPartial empties the line buffer, letting go of one a long line grew.
func (f *followedFile) resetPartial() {
	if cap(f.partial) > tailKeepBuffer {
		f.partial = nil

		return
	}
	f.partial = f.partial[:0]
}

// retire ends a file that will not be read again: its unterminated final line,
// if any, is sent - nothing will complete it now - followed by the End marker.
// shipped says whether everything in it has been read, as for a rotated file
// whose drain has ended; the group then remembers it so no sibling reads it
// again. Either way the file leaves the registry before End is sent, so a
// consumer acting on End sees the registry's final word.
func (t *tailer) retire(f *followedFile, shipped bool) bool {
	defer f.file.Close()
	if shipped {
		t.registry.retire(f)
	} else {
		t.registry.release(f)
	}

	if text, ok := f.takePartial(); ok {
		if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
			return false
		}
	}

	return t.send(&tailLine{Time: time.Now(), Source: f.source, End: true})
}

// flushPartials sends every file's unterminated final line on the way out.
// Nothing will complete them once fling has exited.
func (t *tailer) flushPartials() {
	for _, f := range t.files() {
		text, ok := f.takePartial()
		if !ok {
			continue
		}
		if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
			return
		}
	}
}

// closeAll closes every file on the way out. Each is remembered by the group as
// shipped rather than forgotten: a sibling still making its last open at
// shutdown would otherwise find it unclaimed and read it again from the start.
// The registry reads its fingerprint through the descriptor, so it is retired
// before it is closed.
func (t *tailer) closeAll() {
	for _, f := range t.files() {
		t.registry.retire(f)
		f.file.Close()
	}
}

// errFileTaken - the file belongs to another tailer of the group.
var errFileTaken = errors.New("file is already being read under another name")

// errFileShipped - the group has shipped the file and does not tail it again.
var errFileShipped = errors.New("file was already shipped under another name")

// registryMaxShipped - how many shipped files a registry remembers. It must
// cover every file the glob still matches: one forgotten while it does is read
// again from the start if it is shifted to a new name. logrotate's rotate count
// or an age-based cleanup normally keeps that far below this, so the bound is
// only a backstop against unbounded growth. Each entry - a map slot, a list
// element and the record with its fingerprint - is roughly 150 bytes, so a
// registry at the bound holds about 10 MiB.
const registryMaxShipped = 65536

// registryEvictWarnInterval - the least time between warnings that a registry
// has forgotten shipped files.
const registryEvictWarnInterval = time.Hour

// fingerprintBytes - at most how much of a file's start its fingerprint
// covers. A log's first kilobyte holds its first line or several, timestamps
// included, so two different files - a recycled inode's new content and the
// shipped file it replaced - all but never agree on it, while one pread of
// 1 KiB per check keeps it cheap: a sibling re-checks the file at its path
// every poll, and the glob watcher on every scan. A file that shipped less
// than this is fingerprinted on what it shipped.
const fingerprintBytes = 1024

// fileRegistry - the files a group of tailers - one glob input's - holds open,
// current and draining, and the files they have shipped. A pattern like
// app.log* matches each name a file is rotated to, and logrotate shifts the
// numbered names along on every rotation, so the same file turns up under
// name after name. Whichever tailer opened it first owns it until it is
// retired; after that it is remembered as shipped and no tailer of the group
// opens it again, under any name. Lines appended to it after that are not
// shipped. Every method is a no-op on nil, which a tailer for a single path
// uses.
type fileRegistry struct {
	mu   sync.Mutex
	open map[*followedFile]heldFile
	// shipped - each shipped file's element in order, which holds them oldest
	// first, at most maxShipped of them.
	shipped    map[fileID]*list.Element
	order      *list.List
	maxShipped int

	// pattern - the glob the group follows, for logging.
	pattern string
	// lastEvictWarn, evictedSince - when forgetting shipped files was last
	// warned of, and how many have been forgotten since.
	lastEvictWarn time.Time
	evictedSince  int

	// readAt - if set, used in place of File.ReadAt to read a fingerprint.
	// Only tests set it, before any tailer of the group starts, to make the
	// read fail.
	readAt func(file *os.File, p []byte, off int64) (int, error)
}

// heldFile - an open file and the tailer holding it.
type heldFile struct {
	info  os.FileInfo
	owner *tailer
}

// fileID - a file's identity: what os.SameFile compares, small enough to keep
// many of.
type fileID struct{ dev, ino uint64 }

func fileIDOf(info os.FileInfo) (fileID, bool) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fileID{}, false
	}

	return fileID{dev: uint64(st.Dev), ino: uint64(st.Ino)}, true
}

// shippedFile - a file the group has shipped: its identity, and a hash of its
// first length bytes, and its size when it was retired. The inode alone is not
// enough - a filesystem recycles a deleted file's inode number for new content
// - so a later file is this one only if it also starts with the same bytes and
// is no smaller: a shipped file only grows. The size catches a recycled inode
// whose new file starts with the same bytes - a log that writes a fixed header
// - which the fingerprint alone cannot tell apart; such a file is almost
// always still smaller than the shipped one when it is first checked.
type shippedFile struct {
	id     fileID
	length int64
	sum    [sha256.Size]byte
	size   int64
}

// fingerprint hashes file's first n bytes, read through the descriptor
// without moving its offset. ok is false if the file holds fewer than n bytes:
// the read came up short. err is set if the read failed for any other reason -
// EIO, ESTALE - which says nothing about what the file holds.
func (r *fileRegistry) fingerprint(file *os.File, n int64) (sum [sha256.Size]byte, ok bool, err error) {
	readAt := file.ReadAt
	if r.readAt != nil {
		readAt = func(p []byte, off int64) (int, error) { return r.readAt(file, p, off) }
	}
	buf := make([]byte, n)
	read, err := readAt(buf, 0)
	if read == len(buf) {
		return sha256.Sum256(buf), true, nil
	}
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return sum, false, nil
	}

	return sum, false, err
}

// matches reports whether the open file described by info is this shipped
// file: the same inode, at least as large as it was when retired and as what
// was fingerprinted, starting with the same bytes. A file smaller than either
// is not; a fingerprint that cannot be read is neither verdict, and returns
// the error.
func (r *fileRegistry) matches(s shippedFile, file *os.File, info os.FileInfo) (bool, error) {
	if info.Size() < s.size || info.Size() < s.length {
		return false, nil
	}
	sum, ok, err := r.fingerprint(file, s.length)
	if err != nil {
		return false, err
	}

	return ok && sum == s.sum, nil
}

func newFileRegistry() *fileRegistry {
	return &fileRegistry{
		open:       map[*followedFile]heldFile{},
		shipped:    map[fileID]*list.Element{},
		order:      list.New(),
		maxShipped: registryMaxShipped,
	}
}

// claim records f, freshly opened, as owner's - unless another tailer of the
// group holds the same file, when it returns errFileTaken, or the group has
// shipped it, when it returns errFileShipped. Checking and recording happen
// under one lock, so two siblings opening the same file at once cannot both
// win, and a file cannot be shipped between the check and the claim.
//
// A shipped file's inode holding different content is a new file: it is
// claimed, and the old record is dropped. One whose start cannot be read is
// neither: it is not claimed, the record is kept, and the read error is
// returned, so the tailer retries it as it would a failed open.
func (r *fileRegistry) claim(owner *tailer, f *followedFile) error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.held(f.info, owner) {
		return errFileTaken
	}
	if s, ok := r.shippedRecord(f.info); ok {
		same, err := r.matches(s, f.file, f.info)
		if err != nil {
			return fmt.Errorf("checking whether the file was already shipped: %w", err)
		}
		if same {
			return errFileShipped
		}
		r.forget(s.id)
	}
	r.open[f] = heldFile{info: f.info, owner: owner}

	return nil
}

// release stops holding f without counting it as shipped: the tailer could not
// finish opening it, or is reopening the path.
func (r *fileRegistry) release(f *followedFile) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.open, f)
}

// retire stops holding f and remembers it as shipped, so no tailer of the
// group opens it again. f's descriptor must still be open: the fingerprint is
// read through it.
//
// Only a file that shipped something - or was skipped past, in tail mode - is
// remembered, and only while it still has a name: a file with no links left
// can never turn up at a path again, and remembering its inode would only
// mistake the next file given that number for it. A file whose start cannot
// be read back - it has shrunk since - is not remembered either: what is
// there now is not what shipped. Nor is one whose start fails to read, which
// is logged: the glob will read it again from the start if it finds it under
// another name.
func (r *fileRegistry) retire(f *followedFile) {
	if r == nil {
		return
	}
	defer func() {
		r.mu.Lock()
		delete(r.open, f)
		r.mu.Unlock()
	}()

	if f.consumed <= 0 {
		return
	}
	info, err := f.file.Stat()
	if err != nil {
		return
	}
	if st, ok := info.Sys().(*syscall.Stat_t); !ok || st.Nlink == 0 {
		return
	}
	id, ok := fileIDOf(info)
	if !ok {
		return
	}
	length := min(f.consumed, fingerprintBytes)
	sum, ok, err := r.fingerprint(f.file, length)
	if err != nil {
		log.WithFields(log.Fields{"path": f.file.Name(), "error": err}).
			Warn("Couldn't read the start of a shipped file, so it cannot be remembered as shipped; if the glob finds it under another name it will be read again from the start")
		return
	}
	if !ok {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	r.forget(id)
	r.shipped[id] = r.order.PushBack(shippedFile{id: id, length: length, sum: sum, size: info.Size()})
	for r.order.Len() > r.maxShipped {
		oldest := r.order.Front()
		r.order.Remove(oldest)
		delete(r.shipped, oldest.Value.(shippedFile).id)
		r.evicted()
	}
}

// evicted notes that a shipped file was forgotten, warning at most once per
// registryEvictWarnInterval. The caller holds mu.
func (r *fileRegistry) evicted() {
	r.evictedSince++
	if !r.lastEvictWarn.IsZero() && time.Since(r.lastEvictWarn) < registryEvictWarnInterval {
		return
	}
	log.WithFields(log.Fields{"path": r.pattern, "forgotten": r.evictedSince, "remembered": r.maxShipped}).
		Warn("Forgot a shipped file to stay within the limit; if the glob still matches it and it is renamed, it will be read again from the start")
	r.lastEvictWarn = time.Now()
	r.evictedSince = 0
}

// held reports whether a tailer of the group other than except holds info's
// file. The caller holds mu.
func (r *fileRegistry) held(info os.FileInfo, except *tailer) bool {
	for _, h := range r.open {
		if h.owner != except && os.SameFile(h.info, info) {
			return true
		}
	}

	return false
}

// shippedRecord returns the record for info's inode, if the group has shipped
// a file with it. The caller holds mu.
func (r *fileRegistry) shippedRecord(info os.FileInfo) (shippedFile, bool) {
	id, ok := fileIDOf(info)
	if !ok {
		return shippedFile{}, false
	}
	e, ok := r.shipped[id]
	if !ok {
		return shippedFile{}, false
	}

	return e.Value.(shippedFile), true
}

// forget drops id from the shipped files. The caller holds mu.
func (r *fileRegistry) forget(id fileID) {
	if e, ok := r.shipped[id]; ok {
		r.order.Remove(e)
		delete(r.shipped, id)
	}
}

// owns reports whether a tailer in the group holds the file at path open.
func (r *fileRegistry) owns(path string) bool {
	if r == nil {
		return false
	}
	info, err := os.Stat(path)
	if err != nil {
		return false
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	return r.held(info, nil)
}

// taken reports whether the file at path is not for a new tailer: one in the
// group holds it, or it is a file the group has shipped - or may be, its
// start failing to read. A path that cannot be opened as a regular file is
// not taken; the tailer started on it will find out for itself.
func (r *fileRegistry) taken(path string) bool {
	if r == nil {
		return false
	}
	file, info, err := openRegular(path)
	if err != nil {
		return false
	}
	defer file.Close()

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.held(info, nil) {
		return true
	}
	s, ok := r.shippedRecord(info)
	if !ok {
		return false
	}
	same, err := r.matches(s, file, info)

	return err != nil || same
}

// globWatch - which paths a glob watcher has started tailers for, and which it
// skipped because their file was taken. Whether a path is skipped is decided
// by the registry on every scan; skipped only remembers which file it was last
// skipped for, so the skip is logged once rather than every scan.
type globWatch struct {
	registry *fileRegistry
	watched  map[string]bool
	skipped  map[string]os.FileInfo
}

func newGlobWatch(registry *fileRegistry) *globWatch {
	return &globWatch{registry: registry, watched: map[string]bool{}, skipped: map[string]os.FileInfo{}}
}

// newPaths takes the paths a scan matched and returns those to start a tailer
// on: not started before, and holding a file no tailer of the group holds or
// has shipped. A path that cannot be statted is left for the next scan.
func (w *globWatch) newPaths(paths []string) []string {
	var start []string
	matched := make(map[string]bool, len(paths))
	for _, path := range paths {
		matched[path] = true
		if w.watched[path] {
			continue
		}
		info, err := os.Stat(path)
		if err != nil {
			continue
		}
		if !info.Mode().IsRegular() {
			// A named pipe, a device: never tailed, and opening one to find
			// that out disturbs it. Not marked watched, so a regular file
			// later at this name is picked up.
			continue
		}
		// Asked afresh on every scan: the same inode is not the same verdict.
		// An inode is recycled for new content, a held file is let go.
		if w.registry.taken(path) {
			// A file rotated to a name the pattern also matches: the tailer
			// that followed it is draining it, or already has.
			if prev, ok := w.skipped[path]; !ok || !os.SameFile(prev, info) {
				log.WithFields(log.Fields{"path": path}).Debug("Glob matched a file already being read, or shipped, under another name; skipping")
			}
			w.skipped[path] = info

			continue
		}
		delete(w.skipped, path)
		w.watched[path] = true
		start = append(start, path)
	}

	// Forget skipped paths that no longer match, so the map tracks what is
	// there rather than every name ever seen.
	for path := range w.skipped {
		if !matched[path] {
			delete(w.skipped, path)
		}
	}

	return start
}

// send hands line to the consumer, returning false once stopped. It keeps an
// eye on the path on the tailer's one schedule, nextCheck, so each file
// rotated in is opened while it is there to open; otherwise two rotations
// during one wait lose the file in between. The schedule spans sends: a
// consumer taking a line just faster than the poll never blocks one send for
// a whole interval, and a batch of such sends must not run unchecked.
func (t *tailer) send(line *tailLine) bool {
	for {
		if !time.Now().Before(t.nextCheck) {
			t.watchPath()
		}

		select {
		case t.Lines <- line:
			return true
		case <-t.stop:
			return false
		default:
		}

		timer := time.NewTimer(time.Until(t.nextCheck))
		select {
		case t.Lines <- line:
			timer.Stop()
			return true
		case <-t.stop:
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

// watchPath is the rotation half of checkCurrent, for use while blocked on the
// consumer. Truncation waits for the main loop: rewinding now would discard
// whatever reader has buffered.
func (t *tailer) watchPath() {
	t.nextCheck = time.Now().Add(t.pollInterval)
	if t.finishStarted {
		return
	}
	if t.current == nil {
		t.openCurrent()

		return
	}
	t.checkRotation()
}

func (t *tailer) sleep() bool {
	if t.asleep != nil {
		t.asleep()
	}
	timer := time.NewTimer(t.pollInterval)
	defer timer.Stop()

	// Once the finish has begun, a closed finish channel must not cut every
	// sleep short.
	finish := t.finish
	if t.finishStarted {
		finish = nil
	}

	select {
	case <-timer.C:
		return true
	case <-finish:
		// Read once more straight away rather than waiting out the poll.
		return true
	case <-t.stop:
		return false
	}
}
