package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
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
// and checks the path itself, so a rotation is noticed on the next pass however
// long the reader was blocked.
//
// A rotated file is not abandoned. It moves to a draining list and is read
// alongside the new file until it has been at EOF and quiet for drainWindow.
// Writers that have not reopened yet keep appending to it, sometimes for
// minutes: fling's own rotations rename the file, and an application that only
// reopens its logs when it restarts writes to the renamed file until then. Those lines exist nowhere else.
//
// Lines from different files interleave, so each carries the Source it came
// from, and a file's last delivery is an End marker. A consumer assembling
// multi-line records keeps one assembler per Source and retires it on End.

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
)

// tailLine - one delivery from the tailer. Either a complete line, without its
// newline, or with End set and no Text, the last delivery for that Source.
type tailLine struct {
	Text   string
	Time   time.Time
	Source int
	End    bool
}

// followedFile - one open file and the read state that belongs to it.
type followedFile struct {
	source  int
	file    *os.File
	info    os.FileInfo
	reader  *bufio.Reader
	partial []byte
	// lastRead - when bytes last came from this file; drives the drain window.
	lastRead time.Time
}

// tailer - follows one path. Lines is unbuffered and is closed only after Stop.
type tailer struct {
	Lines chan *tailLine

	path         string
	fromStart    bool
	pollInterval time.Duration
	drainWindow  time.Duration

	stop       chan struct{}
	finish     chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	finishOnce sync.Once

	// firstOpenAttempted - closed once the first attempt to open the path has
	// completed, whether or not it succeeded. Only tests wait on it.
	firstOpenAttempted chan struct{}

	// Owned by the run goroutine.
	current    *followedFile
	draining   []*followedFile
	nextSource int
}

// newTailer starts following path. With fromStart false the first open seeks to
// the end, so content present when fling started is skipped; every later open -
// a rotated-in file, or a path that did not exist yet - reads from the start,
// since all of that content is new.
func newTailer(path string, fromStart bool) *tailer {
	return startTailer(path, fromStart, tailPollInterval, tailDrainWindow)
}

func startTailer(path string, fromStart bool, pollInterval, drainWindow time.Duration) *tailer {
	t := &tailer{
		Lines:        make(chan *tailLine),
		path:         path,
		fromStart:    fromStart,
		pollInterval: pollInterval,
		drainWindow:  drainWindow,
		stop:         make(chan struct{}),
		finish:       make(chan struct{}),
		done:         make(chan struct{}),

		firstOpenAttempted: make(chan struct{}),
	}
	go t.run()

	return t
}

// Stop ends the tailer and waits for it to exit. A line the consumer has not
// received yet is abandoned rather than blocking the exit, and Lines is closed.
func (t *tailer) Stop() {
	t.stopOnce.Do(func() { close(t.stop) })
	<-t.done
}

// Finish asks the tailer to deliver everything already written - to EOF on the
// current file and on every rotated file still draining, unterminated final
// lines included - and then close Lines. It does not wait; the consumer keeps
// receiving until Lines closes. Used on shutdown, where every line written
// before the signal should ship.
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

	first := true
	for {
		if t.current == nil {
			// Only content that existed when fling started is skipped. If the
			// first attempt finds nothing, whatever appears later was written
			// since, and seeking past it would lose it.
			err := t.open(first)
			if first {
				close(t.firstOpenAttempted)
			}
			first = false
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Couldn't open file to tail")
			}
		}

		allAtEOF := true

		if t.current != nil {
			atEOF, ok := t.read(t.current)
			if !ok {
				return
			}
			allAtEOF = allAtEOF && atEOF
		}

		kept := t.draining[:0]
		for _, f := range t.draining {
			atEOF, ok := t.read(f)
			if !ok {
				return
			}
			allAtEOF = allAtEOF && atEOF

			if atEOF && time.Since(f.lastRead) >= t.drainWindow {
				if !t.retire(f) {
					return
				}

				continue
			}
			kept = append(kept, f)
		}
		t.draining = kept

		if allAtEOF {
			if t.finishing() {
				t.flushPartials()

				return
			}
			if !t.sleep() {
				return
			}
		}

		if t.current != nil {
			t.checkCurrent()
		}
	}
}

func (t *tailer) open(first bool) error {
	file, err := os.Open(t.path)
	if err != nil {
		return err
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()

		return err
	}

	if first && !t.fromStart {
		if _, err := file.Seek(0, io.SeekEnd); err != nil {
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
	}
	t.nextSource++
	log.WithFields(log.Fields{"path": t.path}).Info("Following file")

	return nil
}

// checkCurrent compares the current file with what is at the path now. A
// rotated file moves to the draining list and the next pass opens the new one;
// a truncated one is read again from the start.
func (t *tailer) checkCurrent() {
	f := t.current

	current, err := os.Stat(t.path)
	if err != nil || !os.SameFile(f.info, current) {
		// Renamed away, deleted, or unreadable: nothing more reaches this file
		// through the path, but writers holding it open may still append.
		log.WithFields(log.Fields{"path": t.path}).Info("File rotated, draining the old file while following the new one")
		f.lastRead = time.Now()
		t.draining = append(t.draining, f)
		t.current = nil

		return
	}

	// The handle's offset is at least everything read so far, and a file is
	// never smaller than an untouched handle's offset - unless it was truncated
	// in place (copytruncate).
	offset, err := f.file.Seek(0, io.SeekCurrent)
	if err != nil || current.Size() >= offset {
		return
	}

	log.WithFields(log.Fields{"path": t.path}).Info("File truncated, reading from the start")
	if _, err := f.file.Seek(0, io.SeekStart); err != nil {
		// Can't rewind this handle, so reopen the path from the start.
		f.file.Close()
		t.current = nil

		return
	}
	f.reader.Reset(f.file)
	f.partial = f.partial[:0]
}

// read sends up to tailReadBatch complete lines from f. An unterminated tail is
// held back until its newline arrives, so a line caught mid-write is never split
// in two. It reports whether f is at EOF, and false for ok once stopped.
func (t *tailer) read(f *followedFile) (atEOF bool, ok bool) {
	for sent := 0; sent < tailReadBatch; sent++ {
		chunk, err := f.reader.ReadBytes('\n')
		if len(chunk) > 0 {
			f.lastRead = time.Now()
			f.partial = append(f.partial, chunk...)
		}

		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Error reading tailed file")
			}

			return true, true
		}

		text := string(bytes.TrimRight(f.partial, "\n"))
		f.partial = f.partial[:0]
		if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
			return false, false
		}
	}

	return false, true
}

// retire ends a drained file: its unterminated final line, if any, is sent -
// nothing will complete it now - followed by the End marker.
func (t *tailer) retire(f *followedFile) bool {
	defer f.file.Close()

	if len(f.partial) > 0 {
		text := string(f.partial)
		f.partial = f.partial[:0]
		if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
			return false
		}
	}

	log.WithFields(log.Fields{"path": t.path}).Info("Finished draining rotated file")

	return t.send(&tailLine{Time: time.Now(), Source: f.source, End: true})
}

// flushPartials sends every file's unterminated final line on the way out.
// Nothing will complete them once fling has exited.
func (t *tailer) flushPartials() {
	files := t.draining
	if t.current != nil {
		files = append([]*followedFile{t.current}, files...)
	}

	for _, f := range files {
		if len(f.partial) == 0 {
			continue
		}
		text := string(f.partial)
		f.partial = f.partial[:0]
		if !t.send(&tailLine{Text: text, Time: time.Now(), Source: f.source}) {
			return
		}
	}
}

func (t *tailer) closeAll() {
	if t.current != nil {
		t.current.file.Close()
	}
	for _, f := range t.draining {
		f.file.Close()
	}
}

func (t *tailer) send(line *tailLine) bool {
	select {
	case t.Lines <- line:
		return true
	case <-t.stop:
		return false
	}
}

func (t *tailer) sleep() bool {
	timer := time.NewTimer(t.pollInterval)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-t.finish:
		// Read once more straight away rather than waiting out the poll.
		return true
	case <-t.stop:
		return false
	}
}
