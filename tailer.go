package main

import (
	"bufio"
	"errors"
	"io"
	"os"
	"slices"
	"sync"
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
	tailReadBatch = 500
	// tailMaxLine - the default line cap: the most of one line delivered, and
	// so the most of it ever held in memory. A longer line arrives once, as its
	// first tailMaxLine bytes marked Truncated, and the rest of it up to its
	// newline is read and discarded. Splitting it into several lines instead
	// would hand on pieces that are each wrong - a JSON event cut in two is two
	// events no parser accepts - and multiply one runaway line into many
	// events. It matches multiline's max_bytes default, the size fling already
	// bounds an assembled record to.
	tailMaxLine = 256 << 10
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
	target int64
}

// finished reports whether a finishing tailer is done with f: read to its
// target, finishing any line that crosses it, or to EOF if the file has shrunk
// since. A file failing to read is not done, whatever its offset says.
func (f *followedFile) finished() bool {
	if f.readErr != "" {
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
	// finishStarted - Finish has been seen and the path reconciled. From here
	// the set of files is fixed but for truncation, and each has a target.
	finishStarted bool
}

// newTailer starts following path. With fromStart false the first open seeks to
// the end, so content present when fling started is skipped; every later open -
// a rotated-in file, or a path that did not exist yet - reads from the start,
// since all of that content is new.
//
// maxLine is the line cap; zero or less means tailMaxLine.
func newTailer(path string, fromStart bool, maxLine int, registry *fileRegistry) *tailer {
	t := newTailerState(path, fromStart, tailPollInterval, tailDrainWindow, registry)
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
		if !t.finishStarted && t.finishing() {
			t.beginFinish()
		}
		if t.current == nil && !t.finishStarted {
			t.openCurrent()
		}

		// idle - no file has more to read right now, so sleep before the next
		// pass.
		idle := true
		// atEOF - the file read as current reached EOF, so nothing is buffered
		// that a rewind after truncation would discard.
		current, atEOF := t.current, false

		if current != nil {
			res, ok := t.read(current)
			if !ok {
				return
			}
			idle = idle && res != readBatchFull
			atEOF = res == readAtEOF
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
				if !t.retire(f) {
					return
				}
			}
		}

		if t.current != nil {
			if !t.checkCurrent(atEOF && t.current == current) {
				return
			}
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

// beginFinish reconciles the path - a rotation since it was last checked moves
// the current file to draining and opens the new one, and a missing current
// file gets one last try - and then gives every file its target. Whatever was
// learned about EOF before now is forgotten: the path's state is decided again
// on the next read.
func (t *tailer) beginFinish() {
	t.finishStarted = true

	if t.current != nil {
		t.checkRotation()
	} else {
		t.openCurrent()
	}

	for _, f := range t.files() {
		f.target = finishTarget(f)
		f.atEOF = false
	}
}

// finishTarget is f's size now, or what has been taken into its buffer if that
// is more - a truncated file's buffered lines still count.
func finishTarget(f *followedFile) int64 {
	target := f.consumed + int64(f.reader.Buffered())
	if info, err := f.file.Stat(); err == nil && info.Size() > target {
		target = info.Size()
	}

	return target
}

// doneWith reports whether f needs no more reading: only ever once finishing.
func (t *tailer) doneWith(f *followedFile) bool {
	return t.finishStarted && f.finished()
}

func (t *tailer) allFinished() bool {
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

	switch {
	case err == nil:
		t.skipExisting = false
		t.openErr = ""
	case errors.Is(err, os.ErrNotExist):
		// Whatever appears at the path later was written since startup, and
		// seeking past it would lose it.
		t.skipExisting = false
		t.openErr = ""
	default:
		if msg := err.Error(); msg != t.openErr {
			t.openErr = msg
			log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Couldn't open file to tail")
		}
	}
}

func (t *tailer) open() error {
	file, err := os.Open(t.path)
	if err != nil {
		return err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()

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

	var offset int64
	if t.skipExisting {
		if offset, err = file.Seek(0, io.SeekEnd); err != nil {
			file.Close()

			return err
		}
	}

	t.current = &followedFile{
		source:   t.nextSource,
		file:     file,
		info:     info,
		reader:   bufio.NewReader(file),
		lastRead: time.Now(),
		consumed: offset,
	}
	t.nextSource++
	t.registry.add(t.current)
	log.WithFields(log.Fields{"path": t.path}).Info("Following file")

	return nil
}

// checkCurrent compares the current file with what is at the path now. A
// rotated file moves to the draining list and the new one is opened; a
// truncated one is read again from the start. Truncation is only looked for
// once the file is at EOF, with nothing buffered that a rewind would discard.
// Once finishing, rotation was settled when the finish began. It returns false
// once stopped.
func (t *tailer) checkCurrent(atEOF bool) bool {
	f := t.current

	if !t.finishStarted && t.checkRotation() == nil {
		return true
	}
	if !atEOF {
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
// before that file is rotated away too. It returns what is at the path when
// that is still the current file, and nil otherwise.
func (t *tailer) checkRotation() os.FileInfo {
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

		return nil
	}
	t.statErr = ""

	if err == nil && os.SameFile(f.info, current) {
		return current
	}

	// Renamed away or deleted: nothing more reaches this file through the
	// path, but writers holding it open may still append.
	log.WithFields(log.Fields{"path": t.path}).Info("File rotated, draining the old file while following the new one")
	f.lastRead = time.Now()
	t.draining = append(t.draining, f)
	t.current = nil
	t.openCurrent()

	return nil
}

// restartTruncated reads a truncated file again from the start. What was there
// before has ended: its unterminated tail ships and its End follows, and the
// new content gets a Source of its own, so a record from before cannot absorb
// lines from after. It returns false once stopped.
func (t *tailer) restartTruncated(f *followedFile) bool {
	log.WithFields(log.Fields{"path": t.path}).Info("File truncated, reading from the start")

	if _, err := f.file.Seek(0, io.SeekStart); err != nil {
		// Can't rewind this handle: end it, and reopen the path from the start.
		log.WithFields(log.Fields{"path": t.path, "error": err}).Warn("Couldn't rewind truncated file, reopening it")
		t.current = nil

		return t.retire(f)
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
		f.target = finishTarget(f)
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
		if t.doneWith(f) {
			return readDone, true
		}

		// ReadSlice rather than ReadBytes: ReadBytes gathers a whole line before
		// returning, however long it is.
		chunk, err := f.reader.ReadSlice('\n')
		complete := err == nil
		if len(chunk) > 0 {
			f.lastRead = time.Now()
			f.consumed += int64(len(chunk))
			if f.discarding {
				// The rest of a truncated line: dropped unbuffered, until its
				// newline ends it. EOF or an error is still handled below.
				f.discarding = !complete
				if complete || errors.Is(err, bufio.ErrBufferFull) {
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
			f.atEOF = true
			if f.readErr != "" {
				f.readErr = ""
				log.WithFields(log.Fields{"path": t.path}).Info("Reading tailed file again")
			}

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
func (t *tailer) retire(f *followedFile) bool {
	defer f.file.Close()
	defer t.registry.remove(f)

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

func (t *tailer) closeAll() {
	if t.current != nil {
		t.current.file.Close()
		t.registry.remove(t.current)
	}
	for _, f := range t.draining {
		f.file.Close()
		t.registry.remove(f)
	}
}

// fileRegistry - the files a group of tailers holds open, current and draining.
// A glob watcher shares one with the tailers it starts: after app.log is
// rotated to app.log.1, a pattern like app.log* matches app.log.1 as a new
// path, but the tailer that followed app.log is still draining that very file,
// and a second tailer on it would ship its content twice. Every method is a
// no-op on nil.
type fileRegistry struct {
	mu    sync.Mutex
	files map[*followedFile]os.FileInfo
}

func newFileRegistry() *fileRegistry {
	return &fileRegistry{files: map[*followedFile]os.FileInfo{}}
}

func (r *fileRegistry) add(f *followedFile) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.files[f] = f.info
}

func (r *fileRegistry) remove(f *followedFile) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.files, f)
}

// owns reports whether a tailer in the group already holds the file at path.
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
	for _, held := range r.files {
		if os.SameFile(held, info) {
			return true
		}
	}

	return false
}

// send hands line to the consumer, returning false once stopped. While the
// consumer is not receiving it keeps an eye on the path, so each file rotated
// in is opened while it is there to open; otherwise two rotations during one
// wait lose the file in between.
func (t *tailer) send(line *tailLine) bool {
	select {
	case t.Lines <- line:
		return true
	case <-t.stop:
		return false
	default:
	}

	ticker := time.NewTicker(t.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case t.Lines <- line:
			return true
		case <-t.stop:
			return false
		case <-ticker.C:
			t.watchPath()
		}
	}
}

// watchPath is the rotation half of checkCurrent, for use while blocked on the
// consumer. Truncation waits for the main loop: rewinding now would discard
// whatever reader has buffered.
func (t *tailer) watchPath() {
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
