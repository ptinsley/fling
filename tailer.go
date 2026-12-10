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
// there is no watcher. One goroutine reads to EOF, sleeps, and then checks the
// path itself, so a rotation is noticed at the next EOF however long the reader
// was blocked.
//
// On rotation the old file is drained before the new one is opened: read to
// EOF, then kept open until it has been quiet for drainWindow. Writers that have
// not noticed the rotation yet - forked processes each reopen on their own
// schedule - are still appending to the old file, and those lines exist nowhere
// else.

const (
	// tailPollInterval - how long the tailer sleeps at EOF before reading again
	// and checking the path for rotation or truncation.
	tailPollInterval = 250 * time.Millisecond
	// tailDrainWindow - how quiet a rotated file must be before the tailer stops
	// reading it and moves to the new file at the path.
	tailDrainWindow = time.Second
)

// tailLine - one complete line read from the file, without its newline
type tailLine struct {
	Text string
	Time time.Time
}

// tailer - follows one path. Lines is unbuffered and is closed only after Stop.
type tailer struct {
	Lines chan *tailLine

	path         string
	fromStart    bool
	pollInterval time.Duration
	drainWindow  time.Duration

	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once

	// Owned by the run goroutine.
	file    *os.File
	info    os.FileInfo
	reader  *bufio.Reader
	partial []byte
}

// newTailer starts following path. With fromStart false the first open seeks to
// the end, so pre-existing content is skipped; every later open - a rotated-in
// file, or a path that did not exist yet - reads from the start, since all of
// that content is new.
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
		done:         make(chan struct{}),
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

func (t *tailer) run() {
	defer close(t.done)
	defer close(t.Lines)
	defer t.closeFile()

	first := true
	for {
		if t.file == nil {
			// Only content that existed when fling started is skipped. If the
			// first attempt finds nothing, whatever appears later was written
			// since, and seeking past it would lose it.
			err := t.open(first)
			first = false
			if err != nil {
				if !errors.Is(err, os.ErrNotExist) {
					log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Couldn't open file to tail")
				}
				if !t.sleep() {
					return
				}

				continue
			}
		}

		if _, ok := t.readAvailable(); !ok {
			return
		}
		if !t.sleep() {
			return
		}

		switch t.check() {
		case fileRotated:
			if !t.drainRotated() {
				return
			}
		case fileTruncated:
			log.WithFields(log.Fields{"path": t.path}).Info("File truncated, reading from the start")
			if _, err := t.file.Seek(0, io.SeekStart); err != nil {
				// Can't rewind this handle, so reopen the path from the start.
				t.closeFile()

				continue
			}
			t.reader.Reset(t.file)
			t.partial = t.partial[:0]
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

	t.file = file
	t.info = info
	t.reader = bufio.NewReader(file)
	t.partial = t.partial[:0]

	return nil
}

func (t *tailer) closeFile() {
	if t.file != nil {
		t.file.Close()
		t.file = nil
	}
}

// readAvailable sends every complete line up to EOF. An unterminated tail is
// held back until its newline arrives, so a line caught mid-write is never split
// in two. It reports whether any bytes were read, and false for ok once stopped.
func (t *tailer) readAvailable() (readAny bool, ok bool) {
	for {
		chunk, err := t.reader.ReadBytes('\n')
		if len(chunk) > 0 {
			readAny = true
			t.partial = append(t.partial, chunk...)
		}

		if err == nil {
			text := string(bytes.TrimRight(t.partial, "\n"))
			t.partial = t.partial[:0]
			if !t.send(text) {
				return readAny, false
			}

			continue
		}

		if !errors.Is(err, io.EOF) {
			log.WithFields(log.Fields{"path": t.path, "error": err}).Error("Error reading tailed file")
		}

		return readAny, true
	}
}

// drainRotated reads the rotated file until it has been quiet for drainWindow,
// sends any unterminated final line - nothing will complete it now - and closes
// it, so the next pass opens whatever is at the path.
func (t *tailer) drainRotated() bool {
	log.WithFields(log.Fields{"path": t.path}).Info("File rotated, draining before following the new file")

	quietSince := time.Now()
	for time.Since(quietSince) < t.drainWindow {
		readAny, ok := t.readAvailable()
		if !ok {
			return false
		}
		if readAny {
			quietSince = time.Now()
		}
		if !t.sleep() {
			return false
		}
	}

	if len(t.partial) > 0 {
		text := string(t.partial)
		t.partial = t.partial[:0]
		if !t.send(text) {
			return false
		}
	}

	t.closeFile()

	return true
}

type fileState int

const (
	fileUnchanged fileState = iota
	fileRotated
	fileTruncated
)

// check compares the open handle with what is at the path now.
func (t *tailer) check() fileState {
	current, err := os.Stat(t.path)
	if err != nil {
		// Gone, or unreadable: either way nothing more will be written to the
		// path through this handle's file. Drain it and wait for a new one.
		return fileRotated
	}
	if !os.SameFile(t.info, current) {
		return fileRotated
	}

	// At EOF, the handle's offset is everything read so far. A file smaller
	// than that was truncated in place (copytruncate).
	offset, err := t.file.Seek(0, io.SeekCurrent)
	if err == nil && current.Size() < offset {
		return fileTruncated
	}

	return fileUnchanged
}

func (t *tailer) send(text string) bool {
	select {
	case t.Lines <- &tailLine{Text: text, Time: time.Now()}:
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
	case <-t.stop:
		return false
	}
}
