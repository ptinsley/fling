package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
)

// End-to-end coverage of the real publish path: a compiled fling binary tails
// files and ships to a Pub/Sub emulator, and we assert on what actually landed
// on the subscription.
//
// This does not skip. Pub/Sub is the point of the tool, so a missing emulator is
// a broken environment, not a reason to report success — every prerequisite
// check below calls t.Fatal with the command that fixes it.
//
// Every wait here is bounded and every bound is an assertion: on expiry the
// failure names what it was waiting for and what it had instead. Nothing in this
// file sleeps for a fixed duration hoping the system caught up.

const (
	integrationProject = "test-project"
	integrationTopic   = "fling-test"
	integrationSub     = "fling-test-sub"

	// Bounds. Each one fails the test with a diagnostic rather than hanging
	// until go test's global -timeout fires.
	emulatorReadyTimeout = 30 * time.Second
	tailReadyTimeout     = 30 * time.Second
	globDiscoverTimeout  = 20 * time.Second
	messageWaitTimeout   = 60 * time.Second

	// After every expected count is met, keep draining briefly so that a source
	// publishing MORE than expected still trips the exact-count assertion.
	settleDelay = 2 * time.Second

	// Matches the glob_interval in the generated config.
	globInterval = 2
)

type expectation struct {
	Generator     string
	Description   string
	ExpectedCount int
	IsJSON        bool
	// Lines that MUST be present (substring match on "message" field)
	RequiredLines []string
	// Lines that MUST NOT be present
	ForbiddenLines []string
	// Each group holds substrings that MUST all appear in the SAME message.
	// This is what proves multi-line assembly - RequiredLines only proves a
	// substring arrived somewhere, which a shredded record also satisfies.
	RequiredJoined [][]string
	// A value that MUST appear in some message's ECS "log.flags" array
	RequiredFlag string
	// A value that MUST appear in EVERY message's ECS "log.flags" array. Once a
	// limit cuts a record short, the lines after the cut are still that record's
	// tail, so nothing from a truncation scenario may arrive looking whole.
	RequiredFlagOnAll string
	// When set, every message MUST carry "fling.multiline.line_count" and it MUST
	// equal the actual number of newline-separated lines in "message"
	CheckLineCount bool
}

func integrationExpectations() []expectation {
	return []expectation{
		{
			Generator:      "scenario-1-static",
			Description:    "Static file, default read (tail)",
			ExpectedCount:  2,
			RequiredLines:  []string{"static-appended-1", "static-appended-2"},
			ForbiddenLines: []string{"static-prepop-1", "static-prepop-2", "static-prepop-3"},
		},
		{
			Generator:     "scenario-2-static-beginning",
			Description:   "Static file, read_from_beginning",
			ExpectedCount: 5,
			RequiredLines: []string{"beginning-prepop-1", "beginning-prepop-2", "beginning-prepop-3", "beginning-appended-1", "beginning-appended-2"},
		},
		{
			Generator:     "scenario-3-glob",
			Description:   "Glob pattern, default read (tail)",
			ExpectedCount: 2,
			RequiredLines: []string{"glob-appended-1", "glob-appended-2"},
		},
		{
			Generator:     "scenario-4-glob-beginning",
			Description:   "Glob pattern, read_from_beginning",
			ExpectedCount: 3,
			RequiredLines: []string{"glob-beginning-prepop-1", "glob-beginning-prepop-2", "glob-beginning-appended-1"},
		},
		{
			Generator:     "scenario-5-json",
			Description:   "JSON file, read_from_beginning",
			ExpectedCount: 3,
			IsJSON:        true,
			RequiredLines: []string{"json-prepop-1", "json-prepop-2", "json-appended-1"},
		},
		{
			Generator:      "scenario-6-multiline-mysql-error",
			Description:    "Multiline halt_before, MySQL crash backtrace",
			ExpectedCount:  2,
			RequiredLines:  []string{"Shutdown complete"},
			CheckLineCount: true,
			RequiredJoined: [][]string{
				// The whole 5-line crash record must arrive as ONE document.
				{"Assertion failure", "memory trap", "Thread pointer", "my_print_stacktrace"},
			},
		},
		{
			Generator:      "scenario-10-multiline-mysql-slow",
			Description:    "Multiline halt_before, MySQL slow query log incl. omitted # Time:",
			ExpectedCount:  4,
			CheckLineCount: true,
			RequiredJoined: [][]string{
				// Query spanning two SQL lines stays whole.
				{"Id: 12345", "Query_time: 2.345678", "AND created_at"},
				// The entry that omitted "# Time:" must not be swallowed by its
				// neighbour - this is the case a "# Time:"-anchored pattern breaks.
				{"Id: 12346", "Query_time: 1.111", "SELECT COUNT(*)"},
			},
		},
		{
			Generator:      "scenario-7-multiline-nginx-error",
			Description:    "Multiline halt_before, nginx error with app stderr passthrough",
			ExpectedCount:  2,
			RequiredLines:  []string{"upstream server temporarily disabled"},
			CheckLineCount: true,
			RequiredJoined: [][]string{
				{"Passenger: app error", "StatementInvalid", "order.rb:88"},
			},
		},
		{
			Generator:     "scenario-8-multiline-timeout",
			Description:   "Multiline idle timeout flushes an unterminated record",
			ExpectedCount: 1,
			RequiredLines: []string{"lone record awaiting timeout flush"},
		},
		{
			Generator:      "scenario-9-multiline-truncation",
			Description:    "Multiline max_lines truncation is flagged, remainder kept and flagged",
			ExpectedCount:  2,
			CheckLineCount: true,
			RequiredJoined: [][]string{
				{"runaway record begins", "runaway line 1", "runaway line 2"},
			},
			// Cut at 3 lines, so line 3 falls outside the capped record and arrives in
			// a follow-on chunk. Both halves carry the flag: the tail of a record a
			// limit cut short must not look like a record of its own.
			RequiredLines:     []string{"runaway line 3"},
			RequiredFlagOnAll: "multiline_truncated",
		},
	}
}

// hasLogFlag reports whether a message carries flag in ECS log.flags, in either
// shape fling writes: the flat dotted key on a plain-text event, or inside the
// "log" object an is_json source already emitted.
func hasLogFlag(msg map[string]interface{}, flag string) bool {
	raw := msg["log.flags"]
	if nested, ok := msg["log"].(map[string]interface{}); ok {
		raw = nested["flags"]
	}

	flags, ok := raw.([]interface{})
	if !ok {
		return false
	}

	for _, value := range flags {
		if text, ok := value.(string); ok && text == flag {
			return true
		}
	}

	return false
}

// safeBuffer collects a subprocess's output while the test polls it for
// readiness markers.
type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *safeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *safeBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// collector accumulates everything published to the subscription, keyed by the
// injected "generator" field.
//
// Each Pub/Sub message is counted once, by its message ID. The subscription is
// at-least-once: an ack still unflushed when the emulator is frozen, say, has
// its deadline lapse and the message comes round again under the same ID. That
// is the test's subscriber, not fling, and every test here asserts on what
// fling published. A line fling publishes twice is two messages with two IDs,
// so deduping by ID leaves every duplicate check meaning what it says.
type collector struct {
	mu       sync.Mutex
	received map[string][]map[string]interface{}
	total    int
	ids      map[string]bool
	// redelivered - messages received again under an ID already counted.
	redelivered int
}

func newCollector() *collector {
	return &collector{received: map[string][]map[string]interface{}{}, ids: map[string]bool{}}
}

func (c *collector) add(id, gen string, data map[string]interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ids[id] {
		c.redelivered++
		return
	}
	c.ids[id] = true
	c.received[gen] = append(c.received[gen], data)
	c.total++
}

func (c *collector) redeliveries() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.redelivered
}

func (c *collector) totalCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}

func (c *collector) forGenerator(gen string) []map[string]interface{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]map[string]interface{}(nil), c.received[gen]...)
}

func (c *collector) counts() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]int, len(c.received))
	for gen, msgs := range c.received {
		out[gen] = len(msgs)
	}
	return out
}

// waitFor polls cond until it returns true or the bound expires. It reports
// whether cond ever held, leaving the diagnostic to the caller, which knows what
// it was waiting for.
func waitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// requirePrereqs fails with the exact remediation command for whatever is
// missing. The emulator is not optional.
func requirePrereqs(t *testing.T) string {
	t.Helper()

	if _, err := exec.LookPath("gcloud"); err != nil {
		t.Fatal("gcloud CLI not found. Install the Google Cloud SDK: https://cloud.google.com/sdk/docs/install")
	}

	state, err := exec.Command("gcloud", "components", "list",
		"--filter=id:pubsub-emulator", "--format=value(state.name)").Output()
	if err != nil || strings.TrimSpace(string(state)) == "" || strings.Contains(string(state), "Not Installed") {
		t.Fatal("Pub/Sub emulator component not installed. Run: gcloud components install pubsub-emulator")
	}

	if _, err := exec.LookPath("java"); err != nil {
		t.Fatal("java not found on PATH. The Pub/Sub emulator requires a JRE.\n" +
			"  macOS: brew install openjdk@21 && export PATH=\"/opt/homebrew/opt/openjdk@21/bin:$PATH\"")
	}
	// The /usr/bin/java shim on macOS resolves even with no JDK installed, so
	// confirm a runtime actually answers before blaming the emulator later.
	if out, err := exec.Command("java", "-version").CombinedOutput(); err != nil {
		t.Fatalf("java is on PATH but not runnable: %v\n%s\n"+
			"  macOS: brew install openjdk@21 && export PATH=\"/opt/homebrew/opt/openjdk@21/bin:$PATH\"", err, out)
	}

	// Prefer the emulator's own launcher over "gcloud beta emulators pubsub",
	// which needs the beta component. Homebrew installs of the SDK often ship
	// the emulator without beta, and the launcher takes the same host/port.
	root, err := exec.Command("gcloud", "info", "--format=value(installation.sdk_root)").Output()
	if err == nil {
		launcher := filepath.Join(strings.TrimSpace(string(root)),
			"platform", "pubsub-emulator", "bin", "cloud-pubsub-emulator")
		if info, statErr := os.Stat(launcher); statErr == nil && info.Mode()&0111 != 0 {
			return launcher
		}
	}

	beta, err := exec.Command("gcloud", "components", "list",
		"--filter=id:beta", "--format=value(state.name)").Output()
	if err != nil || strings.TrimSpace(string(beta)) == "" || strings.Contains(string(beta), "Not Installed") {
		t.Fatal("need either the emulator launcher or the gcloud beta component. Run: gcloud components install beta")
	}
	return ""
}

func freePort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		t.Fatalf("could not reserve a port for the emulator: %v", err)
	}
	defer listener.Close()
	return listener.Addr().(*net.TCPAddr).Port
}

// emulator - a running Pub/Sub emulator. It runs in its own process group so a
// signal reaches every process it is made of: the gcloud fallback spawns the
// JVM as a child.
type emulator struct {
	host string
	pgid int
}

// signal sends sig to the whole emulator. SIGSTOP freezes it with its
// connections open, so clients see an emulator that never answers - an outage -
// and SIGCONT ends the outage with the topic and everything on it intact.
func (e *emulator) signal(t *testing.T, sig syscall.Signal) {
	t.Helper()
	if err := syscall.Kill(-e.pgid, sig); err != nil {
		t.Fatalf("could not send %v to the emulator: %v", sig, err)
	}
}

// startEmulator boots the emulator and blocks until it answers, or fails the
// test with the emulator's own output.
func startEmulator(t *testing.T, launcher string, port int) *emulator {
	t.Helper()

	host := fmt.Sprintf("localhost:%d", port)
	var cmd *exec.Cmd
	if launcher != "" {
		cmd = exec.Command(launcher, "--host=localhost", fmt.Sprintf("--port=%d", port))
	} else {
		cmd = exec.Command("gcloud", "beta", "emulators", "pubsub", "start",
			"--project="+integrationProject, "--host-port="+host)
	}

	out := &safeBuffer{}
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("could not start the Pub/Sub emulator: %v", err)
	}

	t.Cleanup(func() {
		if cmd.Process != nil {
			// The whole group, stopped or not: killing only the launcher
			// would leave the gcloud fallback's JVM running.
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
		}
	})

	client := &http.Client{Timeout: time.Second}
	ready := waitFor(emulatorReadyTimeout, func() bool {
		if cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			return false
		}
		resp, err := client.Get("http://" + host)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return true
	})
	if !ready {
		t.Fatalf("emulator did not answer on %s within %s\nemulator output:\n%s",
			host, emulatorReadyTimeout, out.String())
	}

	return &emulator{host: host, pgid: cmd.Process.Pid}
}

func writeFixtures(t *testing.T, dir string) {
	t.Helper()

	files := map[string]string{
		// Scenario 1: pre-populated, read_from_beginning=false.
		"static.log": "static-prepop-1\nstatic-prepop-2\nstatic-prepop-3\n",
		// Scenario 2: pre-populated, read_from_beginning=true.
		"static_beginning.log": "beginning-prepop-1\nbeginning-prepop-2\nbeginning-prepop-3\n",
		// Scenario 4: pre-populated glob dir, read_from_beginning=true.
		"glob_beginning/app.log": "glob-beginning-prepop-1\nglob-beginning-prepop-2\n",
		// Scenario 5: pre-populated JSON, read_from_beginning=true.
		"json.log": `{"message":"json-prepop-1","level":"info","service":"test"}` + "\n" +
			`{"message":"json-prepop-2","level":"warn","service":"test"}` + "\n",
		// Scenario 6: a crash backtrace (one record over 5 lines) followed by a
		// separate timestamped line. Expect exactly 2 events.
		"mysql_error.log": `2026-07-28T10:23:45.123456Z 0 [ERROR] [MY-013183] [InnoDB] Assertion failure: trx0trx.cc:1234
InnoDB: We intentionally generate a memory trap.
Thread pointer: 0x7f8b40000f00
Attempting backtrace. You can use the following information to find out
/usr/sbin/mysqld(my_print_stacktrace+0x41) [0x21f0b41]
2026-07-28T10:23:46.000000Z 0 [System] [MY-010910] [Server] Shutdown complete
`,
		// Scenario 10: three queries. The second omits "# Time:" because it
		// landed in the same second as the first, which is why the pattern
		// anchors on "# User@Host:". Expect 4 events: the leading "# Time:"
		// alone, then one per query.
		"mysql_slow.log": `# Time: 2026-07-28T10:23:45.123456Z
# User@Host: app[app] @ 10.0.0.5 [10.0.0.5]  Id: 12345
# Query_time: 2.345678  Lock_time: 0.000123 Rows_sent: 1  Rows_examined: 1000000
SET timestamp=1785316225;
SELECT * FROM orders WHERE customer_id = 42
  AND created_at > '2026-01-01';
# User@Host: app[app] @ 10.0.0.6 [10.0.0.6]  Id: 12346
# Query_time: 1.111  Lock_time: 0.000 Rows_sent: 5  Rows_examined: 900
SELECT COUNT(*) FROM line_items;
# Time: 2026-07-28T10:23:47.000000Z
# User@Host: app[app] @ 10.0.0.7 [10.0.0.7]  Id: 12347
# Query_time: 3.5  Lock_time: 0.0 Rows_sent: 1  Rows_examined: 10
SELECT SLEEP(3);
`,
		// Scenario 7: an entry with app stderr passthrough beneath it, then a
		// second entry. Expect exactly 2 events.
		"nginx_error.log": `2026/07/28 10:23:45 [error] 1234#0: *567 Passenger: app error, client: 10.0.0.1
App 4242 stderr: ActiveRecord::StatementInvalid (Mysql2::Error: Lost connection)
App 4242 stderr:   from /srv/app/models/order.rb:88
2026/07/28 10:23:47 [warn] 1234#0: *568 upstream server temporarily disabled
`,
		// Scenario 8: a lone record is appended later with nothing following it,
		// so only the idle timeout can flush it.
		"timeout.log": "",
		// Scenario 9: max_lines is 3, so the record is cut short and the leftover
		// line arrives in a follow-on chunk that is flagged too. Expect 2 events,
		// both marked multiline_truncated.
		"truncate.log": `2026-07-28T10:23:45.000000Z 0 [ERROR] runaway record begins
runaway line 1
runaway line 2
runaway line 3
`,
	}

	// Scenario 3's glob dir starts empty; the file is created after fling is up.
	if err := os.MkdirAll(filepath.Join(dir, "glob"), 0755); err != nil {
		t.Fatalf("could not create glob dir: %v", err)
	}

	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatalf("could not create dir for %s: %v", name, err)
		}
		if err := os.WriteFile(path, []byte(body), 0644); err != nil {
			t.Fatalf("could not write fixture %s: %v", name, err)
		}
	}
}

func writeConfig(t *testing.T, dir string) string {
	t.Helper()

	const tmpl = `{
  "input": {
    "files": [
      {
        "path": "%[1]s/static.log",
        "is_json": false, "is_glob": false, "read_from_beginning": false,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "scenario-1-static"}]
      },
      {
        "path": "%[1]s/static_beginning.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "scenario-2-static-beginning"}]
      },
      {
        "path": "%[1]s/glob/*.log",
        "is_json": false, "is_glob": true, "glob_interval": %[4]d, "read_from_beginning": false,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "scenario-3-glob"}]
      },
      {
        "path": "%[1]s/glob_beginning/*.log",
        "is_json": false, "is_glob": true, "glob_interval": %[4]d, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "scenario-4-glob-beginning"}]
      },
      {
        "path": "%[1]s/json.log",
        "is_json": true, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "scenario-5-json"}]
      },
      {
        "path": "%[1]s/mysql_error.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "multiline": {
          "start_pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}",
          "mode": "halt_before", "timeout_ms": 500
        },
        "injections": [{"field": "generator", "value": "scenario-6-multiline-mysql-error"}]
      },
      {
        "path": "%[1]s/mysql_slow.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "multiline": {
          "start_pattern": "^# User@Host:",
          "mode": "halt_before", "timeout_ms": 500
        },
        "injections": [{"field": "generator", "value": "scenario-10-multiline-mysql-slow"}]
      },
      {
        "path": "%[1]s/nginx_error.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "multiline": {
          "start_pattern": "^[0-9]{4}/[0-9]{2}/[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2} ",
          "mode": "halt_before", "timeout_ms": 500
        },
        "injections": [{"field": "generator", "value": "scenario-7-multiline-nginx-error"}]
      },
      {
        "path": "%[1]s/timeout.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "multiline": {
          "start_pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}",
          "mode": "halt_before", "timeout_ms": 500
        },
        "injections": [{"field": "generator", "value": "scenario-8-multiline-timeout"}]
      },
      {
        "path": "%[1]s/truncate.log",
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "multiline": {
          "start_pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}",
          "mode": "halt_before", "timeout_ms": 500, "max_lines": 3
        },
        "injections": [{"field": "generator", "value": "scenario-9-multiline-truncation"}]
      }
    ]
  },
  "output": {
    "pubsub": [
      {"name": "test-output", "project": "%[2]s", "topic": "%[3]s", "auth_file": ""}
    ]
  }
}`

	path := filepath.Join(dir, "config.json")
	body := fmt.Sprintf(tmpl, dir, integrationProject, integrationTopic, globInterval)
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}
	return path
}

func buildFling(t *testing.T, dir string) string {
	t.Helper()

	bin := filepath.Join(dir, "fling_test_bin")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("could not build fling: %v\n%s", err, out)
	}
	return bin
}

// appendLines appends to a fixture mid-run, which is how the tail-mode scenarios
// get lines that arrive after fling has seeked to end.
func appendLines(t *testing.T, path string, lines ...string) {
	t.Helper()

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("could not open %s for append: %v", path, err)
	}
	defer file.Close()

	for _, line := range lines {
		if _, err := file.WriteString(line + "\n"); err != nil {
			t.Fatalf("could not append to %s: %v", path, err)
		}
	}
}

// startSubscriber boots an emulator, creates the topic and subscription, and
// starts collecting before any fling process exists so nothing published during
// startup is lost. stop ends the receive and fails the test if it broke.
func startSubscriber(t *testing.T, launcher string) (host string, got *collector, stop func()) {
	t.Helper()

	emu, got, stop := startSubscriberWithEmulator(t, launcher)
	return emu.host, got, stop
}

// startSubscriberWithEmulator is startSubscriber for tests that need to signal
// the emulator itself.
func startSubscriberWithEmulator(t *testing.T, launcher string) (emu *emulator, got *collector, stop func()) {
	t.Helper()

	emu = startEmulator(t, launcher, freePort(t))
	host := emu.host
	t.Setenv("PUBSUB_EMULATOR_HOST", host)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	client, err := pubsub.NewClient(ctx, integrationProject)
	if err != nil {
		t.Fatalf("could not create pubsub client against emulator %s: %v", host, err)
	}
	t.Cleanup(func() { client.Close() })

	topicName := fmt.Sprintf("projects/%s/topics/%s", integrationProject, integrationTopic)
	if _, err := client.TopicAdminClient.CreateTopic(ctx, &pubsubpb.Topic{Name: topicName}); err != nil {
		t.Fatalf("could not create topic %q: %v", topicName, err)
	}
	subName := fmt.Sprintf("projects/%s/subscriptions/%s", integrationProject, integrationSub)
	if _, err := client.SubscriptionAdminClient.CreateSubscription(ctx, &pubsubpb.Subscription{
		Name:  subName,
		Topic: topicName,
	}); err != nil {
		t.Fatalf("could not create subscription %q: %v", subName, err)
	}
	sub := client.Subscriber(subName)
	sub.ReceiveSettings.MaxOutstandingMessages = 1000

	got = newCollector()
	receiveDone := make(chan error, 1)
	go func() {
		receiveDone <- sub.Receive(ctx, func(_ context.Context, msg *pubsub.Message) {
			msg.Ack()

			var data map[string]interface{}
			if err := json.Unmarshal(msg.Data, &data); err != nil {
				t.Logf("skipping unparseable message: %v", err)
				return
			}
			gen, _ := data["generator"].(string)
			got.add(msg.ID, gen, data)
		})
	}()

	stop = func() {
		cancel()
		if err := <-receiveDone; err != nil && ctx.Err() == nil {
			t.Fatalf("subscription receive failed: %v", err)
		}
		if n := got.redeliveries(); n > 0 {
			t.Logf("the subscription redelivered %d messages already received; each was counted once", n)
		}
	}
	return emu, got, stop
}

// startFling runs the compiled binary against the emulator and returns its
// combined output for readiness polling. It is killed when the test ends.
func startFling(t *testing.T, bin, configPath, host string, extraArgs ...string) *safeBuffer {
	t.Helper()

	return startFlingProcess(t, bin, configPath, host, extraArgs...).out
}

// flingProcess is a running fling. Exactly one goroutine calls Wait, and
// everyone else - the test and the cleanup alike - learns of the exit through
// done. Calling Wait twice, or reading ProcessState while Wait runs, is a race.
type flingProcess struct {
	cmd  *exec.Cmd
	out  *safeBuffer
	done chan struct{}
	// err is Wait's result. Read it only after done is closed.
	err error
}

// processKillTimeout bounds how long cleanup waits for a SIGKILLed fling to be
// reaped.
const processKillTimeout = 10 * time.Second

// startFlingProcess is startFling for tests that signal or wait on the process.
// When the test ends, a fling still running is killed and reaped.
func startFlingProcess(t *testing.T, bin, configPath, host string, extraArgs ...string) *flingProcess {
	t.Helper()

	p := &flingProcess{out: &safeBuffer{}, done: make(chan struct{})}
	p.cmd = exec.Command(bin, append([]string{"-c", configPath, "-d"}, extraArgs...)...)
	p.cmd.Env = append(os.Environ(), "PUBSUB_EMULATOR_HOST="+host)
	p.cmd.Stdout = p.out
	p.cmd.Stderr = p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatalf("could not start fling: %v", err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()

	t.Cleanup(func() {
		select {
		case <-p.done:
			return
		default:
		}
		_ = p.cmd.Process.Kill()
		select {
		case <-p.done:
		case <-time.After(processKillTimeout):
			t.Errorf("fling (pid %d) had not exited %s after SIGKILL", p.cmd.Process.Pid, processKillTimeout)
		}
	})
	return p
}

// waitExit waits up to timeout for fling to exit. It reports whether the exit
// happened in time and, if so, Wait's result.
func (p *flingProcess) waitExit(timeout time.Duration) (exited bool, err error) {
	select {
	case <-p.done:
		return true, p.err
	case <-time.After(timeout):
		return false, nil
	}
}

func TestPubSubIntegration(t *testing.T) {
	launcher := requirePrereqs(t)

	dir := t.TempDir()
	writeFixtures(t, dir)
	configPath := writeConfig(t, dir)
	bin := buildFling(t, dir)

	host, got, stopReceiving := startSubscriber(t, launcher)
	flingOut := startFling(t, bin, configPath, host)

	// Everything above ran before fling started, so each fixture's pre-existing
	// content is what a read_from_beginning source must pick up and what a
	// tail-mode source must skip. Everything below is appended while fling is
	// running - that split is the point of these scenarios, not an artifact of
	// how the harness is written, so nothing here may append before the
	// corresponding tail is established.
	for _, name := range []string{
		"static.log", "static_beginning.log", "json.log", "timeout.log",
		"mysql_error.log", "mysql_slow.log", "nginx_error.log", "truncate.log",
	} {
		path := filepath.Join(dir, name)
		if !waitFor(tailReadyTimeout, func() bool {
			return followingFile(flingOut.String(), path)
		}) {
			t.Fatalf("fling never reported following %s within %s\nfling output:\n%s",
				path, tailReadyTimeout, flingOut.String())
		}
	}

	// The publish path is up once fling's own init message lands.
	if !waitFor(tailReadyTimeout, func() bool { return got.totalCount() > 0 }) {
		t.Fatalf("fling's Pub/Sub init message never arrived within %s\nfling output:\n%s",
			tailReadyTimeout, flingOut.String())
	}

	// Every file above logged "Following file", which the tailer emits only
	// after it has opened the file and, in tail mode, seeked to its end. So
	// nothing appended from here on can land ahead of a seek point.

	appendLines(t, filepath.Join(dir, "static.log"), "static-appended-1", "static-appended-2")
	appendLines(t, filepath.Join(dir, "static_beginning.log"), "beginning-appended-1", "beginning-appended-2")

	// Scenario 3: create the file empty so the glob watcher discovers and tails
	// it, and only append once it is actually being followed - otherwise the
	// lines land before the seek-to-end and never ship.
	globFile := filepath.Join(dir, "glob", "app.log")
	if err := os.WriteFile(globFile, nil, 0644); err != nil {
		t.Fatalf("could not create glob file: %v", err)
	}
	if !waitFor(globDiscoverTimeout, func() bool {
		return followingFile(flingOut.String(), globFile)
	}) {
		t.Fatalf("glob watcher never discovered %s within %s (glob_interval=%ds)\nfling output:\n%s",
			globFile, globDiscoverTimeout, globInterval, flingOut.String())
	}
	appendLines(t, globFile, "glob-appended-1", "glob-appended-2")

	appendLines(t, filepath.Join(dir, "glob_beginning", "app.log"), "glob-beginning-appended-1")
	appendLines(t, filepath.Join(dir, "json.log"),
		`{"message":"json-appended-1","level":"error","service":"test"}`)
	// Scenario 8: a record start with nothing after it, so only the idle timeout
	// can flush it.
	appendLines(t, filepath.Join(dir, "timeout.log"),
		"2026-07-28T10:23:48.000000Z 0 [Note] lone record awaiting timeout flush")

	expectations := integrationExpectations()

	// Return as soon as every scenario has its full complement rather than
	// sleeping a fixed interval, then keep draining briefly so an over-publishing
	// source still fails its exact-count check.
	complete := waitFor(messageWaitTimeout, func() bool {
		counts := got.counts()
		for _, exp := range expectations {
			if counts[exp.Generator] < exp.ExpectedCount {
				return false
			}
		}
		return true
	})
	if !complete {
		counts := got.counts()
		var missing []string
		for _, exp := range expectations {
			if counts[exp.Generator] < exp.ExpectedCount {
				missing = append(missing, fmt.Sprintf("  %s: got %d, want %d",
					exp.Generator, counts[exp.Generator], exp.ExpectedCount))
			}
		}
		t.Fatalf("timed out after %s waiting for messages; short by:\n%s\nfling output:\n%s",
			messageWaitTimeout, strings.Join(missing, "\n"), flingOut.String())
	}
	time.Sleep(settleDelay)
	stopReceiving()

	t.Logf("received %d messages across %d generators", got.totalCount(), len(got.counts()))

	for _, exp := range expectations {
		t.Run(exp.Generator, func(t *testing.T) {
			verify(t, exp, got.forGenerator(exp.Generator))
		})
	}
}

// verify asserts one scenario's expectations. Failures are collected rather than
// fatal so a single run reports everything wrong with a scenario at once.
func verify(t *testing.T, exp expectation, msgs []map[string]interface{}) {
	t.Helper()
	t.Logf("%s", exp.Description)

	defer func() {
		if t.Failed() {
			for i, msg := range msgs {
				data, _ := json.Marshal(msg)
				t.Logf("  received [%d] %s", i, data)
			}
		}
	}()

	if len(msgs) != exp.ExpectedCount {
		t.Errorf("got %d messages, want %d", len(msgs), exp.ExpectedCount)
	}

	messageText := func(msg map[string]interface{}) string {
		text, _ := msg["message"].(string)
		return text
	}

	for _, req := range exp.RequiredLines {
		found := false
		for _, msg := range msgs {
			if strings.Contains(messageText(msg), req) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("required line %q not found", req)
		}
	}

	for _, forbidden := range exp.ForbiddenLines {
		for _, msg := range msgs {
			if strings.Contains(messageText(msg), forbidden) {
				t.Errorf("forbidden line %q was present", forbidden)
				break
			}
		}
	}

	// Each group must land in a SINGLE message, which is what proves the record
	// was assembled rather than shredded across events.
	for _, group := range exp.RequiredJoined {
		joined := false
		for _, msg := range msgs {
			text := messageText(msg)
			all := true
			for _, part := range group {
				if !strings.Contains(text, part) {
					all = false
					break
				}
			}
			if all {
				joined = true
				break
			}
		}
		if !joined {
			t.Errorf("no single message contained all of %q (record was not assembled)", group)
		}
	}

	if exp.RequiredFlag != "" {
		found := false
		for _, msg := range msgs {
			if hasLogFlag(msg, exp.RequiredFlag) {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("no message carried log.flags %q", exp.RequiredFlag)
		}
	}

	if exp.RequiredFlagOnAll != "" {
		for i, msg := range msgs {
			if !hasLogFlag(msg, exp.RequiredFlagOnAll) {
				t.Errorf("message [%d] is missing log.flags %q; part of a cut-short record arrived looking whole",
					i, exp.RequiredFlagOnAll)
				break
			}
		}
	}

	if exp.CheckLineCount {
		for _, msg := range msgs {
			want := strings.Count(messageText(msg), "\n") + 1

			raw, ok := msg["fling.multiline.line_count"]
			if !ok {
				t.Error("missing fling.multiline.line_count on a multiline source")
				break
			}
			// JSON numbers decode to float64.
			count, ok := raw.(float64)
			if !ok {
				t.Errorf("fling.multiline.line_count is %T, want a number", raw)
				break
			}
			if int(count) != want {
				t.Errorf("fling.multiline.line_count = %d but message holds %d lines", int(count), want)
				break
			}
		}
	}

	for i, msg := range msgs {
		for _, field := range []string{"fling.source", "@timestamp", "generator"} {
			if _, ok := msg[field]; !ok {
				t.Errorf("message [%d] is missing the %s field", i, field)
			}
		}
	}

	if exp.IsJSON {
		for _, msg := range msgs {
			if _, ok := msg["level"]; !ok {
				t.Error("JSON scenario: missing original 'level' field")
				break
			}
		}
	}
}

// --- Rotation ----------------------------------------------------------------

const (
	// Rotations to perform. Each one must be followed for the next head line
	// to arrive, so one miss fails the test.
	rotationCount = 2
	// Lines per generation, sized past fling's per-output channel (1000
	// events, see the make(chan FlingEvent, 1000) in main.go) so the tailer is
	// still handing lines over when the file is renamed. How long it stays
	// blocked depends on publish speed, which batching made fast, so this no
	// longer guarantees the rename lands mid-handoff. tailer_test.go's
	// TestTailerFollowsARenameWhileBlocked pins that case deterministically;
	// this test is the end-to-end check that every line still ships exactly
	// once across rotations.
	rotationBurst = 1250
	// Lines written to each rotated file after the rename, through a handle
	// opened before it - a writer that has not reopened yet. Written twice: once
	// when fling notices the rotation, and again after the new file's head line
	// has arrived, when fling is already following the new file.
	rotationLateLines = 10
	// What fling logs when it notices a rotation (see drainRotated).
	rotationDetectedLog = "File rotated, draining"
)

// TestRotationIntegration renames the tailed file out from under fling while it
// is busy, the way size-based loggers rotate (log/app.log -> .0), and
// asserts every line from every generation arrives exactly once - including
// lines a lagging writer appends to the old file after the rename.
//
// Each generation starts with a single head line, and the next burst is only
// written once that head has landed. The head is the proof that fling followed
// the rename onto the new file; without that gate a second rename could land
// before the first was followed, and the test would lose a whole generation to
// its own pacing rather than to fling.
func TestRotationIntegration(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "rotation"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)

	// The file exists, empty, before fling starts. read_from_beginning means a
	// line written before the tail opens is still read, so the first head line
	// needs no settle delay to be safe.
	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, nil, 0644); err != nil {
		t.Fatalf("could not create %s: %v", logPath, err)
	}
	configPath := writeSingleFileConfig(t, dir, logPath, generator)

	flingOut := startFling(t, bin, configPath, host)
	if !waitFor(tailReadyTimeout, func() bool {
		return followingFile(flingOut.String(), logPath)
	}) {
		t.Fatalf("fling never reported following %s within %s\nfling output:\n%s",
			logPath, tailReadyTimeout, flingOut.String())
	}

	var written []string
	line := func(gen int, kind string, seq int) string {
		text := fmt.Sprintf("%s gen=%d %s=%d", generator, gen, kind, seq)
		written = append(written, text)
		return text
	}
	arrived := func(text string) bool {
		for _, msg := range got.forGenerator(generator) {
			if msg["message"] == text {
				return true
			}
		}
		return false
	}
	waitArrived := func(text, what string) {
		t.Helper()
		if !waitFor(messageWaitTimeout, func() bool { return arrived(text) }) {
			t.Fatalf("%s: %q never arrived within %s (received %d lines in total)\nfling output (tail):\n%s",
				what, text, messageWaitTimeout, got.counts()[generator], lastLines(flingOut.String(), 40))
		}
	}

	// The previous generation's lagging writer, still holding the rotated file.
	var lateWriter *os.File
	writeLate := func(gen int, kind string) {
		t.Helper()
		for seq := 0; seq < rotationLateLines; seq++ {
			if _, err := lateWriter.WriteString(line(gen, kind, seq) + "\n"); err != nil {
				t.Fatalf("late write to generation %d's rotated file failed: %v", gen, err)
			}
		}
	}

	for gen := 0; gen <= rotationCount; gen++ {
		head := line(gen, "seq", 0)
		appendLines(t, logPath, head)
		if gen == 0 {
			waitArrived(head, "first line")
		} else {
			waitArrived(head, fmt.Sprintf("fling stopped following %s after rotation %d of %d; head of the new file",
				logPath, gen, rotationCount))

			// fling is reading the new file now. The rotated one must still
			// be read: a writer that has not reopened is still appending.
			writeLate(gen-1, "after-follow")
			lateWriter.Close()
		}

		burst := make([]string, 0, rotationBurst-1)
		for seq := 1; seq < rotationBurst; seq++ {
			burst = append(burst, line(gen, "seq", seq))
		}
		appendLines(t, logPath, burst...)

		if gen == rotationCount {
			break
		}

		// The lagging writer opens its handle before the rename and keeps it.
		var err error
		lateWriter, err = os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			t.Fatalf("could not open late writer on %s: %v", logPath, err)
		}

		// Rename once fling has started on the burst and is still working
		// through it, then put a fresh file at the original path. Waiting for
		// the first burst line matters: renaming before the tailer wakes tests
		// the drain rather than the blocked-reader stall this pins down.
		waitArrived(burst[0], fmt.Sprintf("generation %d", gen))
		rotated := fmt.Sprintf("%s.%d", logPath, gen)
		if err := os.Rename(logPath, rotated); err != nil {
			t.Fatalf("could not rotate %s to %s: %v", logPath, rotated, err)
		}
		if err := os.WriteFile(logPath, nil, 0644); err != nil {
			t.Fatalf("could not recreate %s after rotation: %v", logPath, err)
		}

		// Write the late lines only once fling has noticed the rotation, so
		// they land inside its drain of the old file. Written any earlier,
		// they would just be read on the way to EOF and prove nothing.
		if !waitFor(messageWaitTimeout, func() bool {
			return strings.Count(flingOut.String(), rotationDetectedLog) > gen
		}) {
			t.Fatalf("fling never logged %q for rotation %d within %s\nfling output (tail):\n%s",
				rotationDetectedLog, gen+1, messageWaitTimeout, lastLines(flingOut.String(), 40))
		}
		writeLate(gen, "on-detect")
	}

	if !waitFor(messageWaitTimeout, func() bool { return got.counts()[generator] >= len(written) }) {
		t.Fatalf("got %d of %d lines within %s after the final generation\nfling output (tail):\n%s",
			got.counts()[generator], len(written), messageWaitTimeout, lastLines(flingOut.String(), 40))
	}
	time.Sleep(settleDelay)
	stopReceiving()

	seen := make(map[string]int, len(written))
	for _, msg := range got.forGenerator(generator) {
		text, _ := msg["message"].(string)
		seen[text]++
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
	if len(missing) > 0 || len(duplicated) > 0 || len(seen) != len(written) {
		t.Errorf("got %d distinct lines, want %d; %d missing, %d duplicated\n"+
			"first missing: %v\nfirst duplicated: %v",
			len(seen), len(written), len(missing), len(duplicated),
			firstN(missing, 5), firstN(duplicated, 5))
	}
}

// followingFile reports whether fling has logged "Following file" for path. The
// tailer logs it once the file is open and, in tail mode, seeked to its end, so
// after it a test can append without the lines landing ahead of the seek point.
// "Adding tail for file" is no substitute: it is logged before the worker has
// opened anything.
func followingFile(output, path string) bool {
	quotedPath, _ := json.Marshal(path)
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(line, `"msg":"Following file"`) &&
			strings.Contains(line, `"path":`+string(quotedPath)) {
			return true
		}
	}
	return false
}

// lastLines keeps a failure readable: fling runs with -d, so its full output
// is one "Published Message" line per event.
func lastLines(text string, n int) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

func firstN(items []string, n int) []string {
	if len(items) < n {
		return items
	}
	return items[:n]
}

func writeSingleFileConfig(t *testing.T, dir, logPath, generator string) string {
	t.Helper()

	const tmpl = `{
  "input": {
    "files": [
      {
        "path": %q,
        "is_json": false, "is_glob": false, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": %q}]
      }
    ]
  },
  "output": {
    "pubsub": [
      {"name": "test-output", "project": %q, "topic": %q, "auth_file": ""}
    ]
  }
}`

	path := filepath.Join(dir, "config.json")
	body := fmt.Sprintf(tmpl, logPath, generator, integrationProject, integrationTopic)
	if err := os.WriteFile(path, []byte(body), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}
	return path
}

// --- Throughput --------------------------------------------------------------

const (
	// throughputLines is pre-written before fling starts, so the whole backlog
	// is available at once and the only limit is how fast fling publishes.
	throughputLines = 5000
	// throughputTimeout is the bound the backlog must ship within. Publishing
	// one message at a time and waiting on each managed about 80 a second
	// against the emulator, over a minute for this backlog; batched publishing
	// clears it in a few seconds. The gap is wide enough that this measures
	// which of the two fling is doing, not how fast the machine is.
	throughputTimeout = 20 * time.Second
)

// TestPublishThroughput guards against fling falling back to publishing one
// message at a time. A busy app writes faster than that, and once fling's
// backlog passes its output buffer the tailer blocks and lines arrive late -
// or, before the in-tree tailer, not at all.
func TestPublishThroughput(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "throughput"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)

	logPath := filepath.Join(dir, "backlog.log")
	backlog := make([]string, throughputLines)
	for i := range backlog {
		backlog[i] = fmt.Sprintf("%s seq=%d", generator, i)
	}
	if err := os.WriteFile(logPath, []byte(strings.Join(backlog, "\n")+"\n"), 0644); err != nil {
		t.Fatalf("could not write %s: %v", logPath, err)
	}
	configPath := writeSingleFileConfig(t, dir, logPath, generator)

	flingOut := startFling(t, bin, configPath, host)
	if !waitFor(tailReadyTimeout, func() bool {
		return followingFile(flingOut.String(), logPath)
	}) {
		t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
			logPath, tailReadyTimeout, lastLines(flingOut.String(), 40))
	}

	start := time.Now()
	if !waitFor(throughputTimeout, func() bool { return got.counts()[generator] >= throughputLines }) {
		n := got.counts()[generator]
		t.Fatalf("published %d of %d lines in %s (%.0f lines/s); fling is not batching\nfling output (tail):\n%s",
			n, throughputLines, throughputTimeout, float64(n)/throughputTimeout.Seconds(),
			lastLines(flingOut.String(), 20))
	}
	elapsed := time.Since(start)
	t.Logf("published %d lines in %s (%.0f lines/s)",
		throughputLines, elapsed.Round(time.Millisecond), float64(throughputLines)/elapsed.Seconds())

	time.Sleep(settleDelay)
	stopReceiving()

	seen := make(map[string]int, throughputLines)
	for _, msg := range got.forGenerator(generator) {
		text, _ := msg["message"].(string)
		seen[text]++
	}
	var missing, duplicated int
	for _, text := range backlog {
		switch seen[text] {
		case 0:
			missing++
		case 1:
		default:
			duplicated++
		}
	}
	if missing > 0 || duplicated > 0 {
		t.Errorf("%d missing and %d duplicated of %d lines", missing, duplicated, throughputLines)
	}
}

// --- Shutdown ----------------------------------------------------------------

const (
	// shutdownBacklog is written just before SIGTERM, past the 1000-event output
	// channel, so most of it is still in the file or queued when the signal
	// lands. All of it was written before the signal, so all of it must ship.
	shutdownBacklog = 1500
	// shutdownExitTimeout bounds how long fling may take to exit after SIGTERM.
	// Comfortably above the backlog's publish time and below fling's own
	// default --shutdown-timeout, so an exit forced by that deadline still
	// shows up here as a short count rather than a pass.
	shutdownExitTimeout = 8 * time.Second
	// The multiline record's idle timeout is far beyond the test, so only the
	// shutdown flush can emit it.
	shutdownMultilineTimeoutMS = 600000
)

// TestGracefulShutdown sends SIGTERM - what Kubernetes and process supervisors
// send on every deploy and restart - with a backlog unshipped and a multi-line
// record still assembling, and asserts fling ships all of it and exits cleanly.
func TestGracefulShutdown(t *testing.T) {
	launcher := requirePrereqs(t)

	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)

	plainPath := filepath.Join(dir, "plain.log")
	multiPath := filepath.Join(dir, "multi.log")
	for _, path := range []string{plainPath, multiPath} {
		if err := os.WriteFile(path, nil, 0644); err != nil {
			t.Fatalf("could not create %s: %v", path, err)
		}
	}

	configPath := filepath.Join(dir, "config.json")
	config := fmt.Sprintf(`{
  "input": {
    "files": [
      {
        "path": %q, "read_from_beginning": true, "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": "shutdown-plain"}]
      },
      {
        "path": %q, "read_from_beginning": true, "outputs": ["test-output"],
        "multiline": {"start_pattern": "^START", "mode": "halt_before", "timeout_ms": %d},
        "injections": [{"field": "generator", "value": "shutdown-multiline"}]
      }
    ]
  },
  "output": {
    "pubsub": [{"name": "test-output", "project": %q, "topic": %q, "auth_file": ""}]
  }
}`, plainPath, multiPath, shutdownMultilineTimeoutMS, integrationProject, integrationTopic)
	if err := os.WriteFile(configPath, []byte(config), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}

	fling := startFlingProcess(t, bin, configPath, host)
	flingOut := fling.out
	for _, path := range []string{plainPath, multiPath} {
		if !waitFor(tailReadyTimeout, func() bool { return followingFile(flingOut.String(), path) }) {
			t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
				path, tailReadyTimeout, lastLines(flingOut.String(), 40))
		}
	}

	// Prove the publish path is up before loading it, so a failure below is
	// about shutdown and not about startup.
	appendLines(t, plainPath, "shutdown-plain ready")
	if !waitFor(messageWaitTimeout, func() bool { return got.counts()["shutdown-plain"] > 0 }) {
		t.Fatalf("first line never arrived within %s\nfling output (tail):\n%s",
			messageWaitTimeout, lastLines(flingOut.String(), 40))
	}

	backlog := make([]string, shutdownBacklog)
	for i := range backlog {
		backlog[i] = fmt.Sprintf("shutdown-plain seq=%d", i)
	}
	appendLines(t, plainPath, backlog...)
	appendLines(t, multiPath, "START the record in progress", "  its continuation")

	if err := fling.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("could not signal fling: %v", err)
	}

	exited, exitErr := fling.waitExit(shutdownExitTimeout)
	if !exited {
		t.Fatalf("fling had not exited %s after SIGTERM\nfling output (tail):\n%s",
			shutdownExitTimeout, lastLines(flingOut.String(), 20))
	}
	if exitErr != nil {
		t.Errorf("fling exited with %v after SIGTERM, want a clean exit\nfling output (tail):\n%s",
			exitErr, lastLines(flingOut.String(), 20))
	}

	// fling has exited, so everything it published is already on the
	// subscription; this only waits for delivery to the test's receiver.
	wantPlain := append([]string{"shutdown-plain ready"}, backlog...)
	waitFor(messageWaitTimeout, func() bool {
		return got.counts()["shutdown-plain"] >= len(wantPlain) && got.counts()["shutdown-multiline"] >= 1
	})
	time.Sleep(settleDelay)
	stopReceiving()

	// A count alone would pass a missing line made up for by a duplicate, so
	// every line written before SIGTERM must have arrived exactly once.
	seen := make(map[string]int, len(wantPlain))
	for _, msg := range got.forGenerator("shutdown-plain") {
		text, _ := msg["message"].(string)
		seen[text]++
	}
	var missing, duplicated []string
	for _, text := range wantPlain {
		switch seen[text] {
		case 0:
			missing = append(missing, text)
		case 1:
		default:
			duplicated = append(duplicated, text)
		}
		delete(seen, text)
	}
	var unexpected []string
	for text := range seen {
		unexpected = append(unexpected, text)
	}
	if len(missing) > 0 || len(duplicated) > 0 || len(unexpected) > 0 {
		t.Errorf("of %d plain lines written before SIGTERM: %d missing (first: %q), %d duplicated (first: %q), "+
			"%d unexpected (first: %q)\nfling output (tail):\n%s",
			len(wantPlain), len(missing), firstN(missing, 5), len(duplicated), firstN(duplicated, 5),
			len(unexpected), firstN(unexpected, 5), lastLines(flingOut.String(), 20))
	}

	records := got.forGenerator("shutdown-multiline")
	if len(records) != 1 {
		t.Fatalf("got %d multiline records, want the 1 assembling at SIGTERM", len(records))
	}
	if text, _ := records[0]["message"].(string); text != "START the record in progress\n  its continuation" {
		t.Errorf("multiline record = %q, want both lines joined", text)
	}
	if !hasLogFlag(records[0], multilineTruncatedFlag) {
		t.Errorf("record flushed by shutdown is missing log.flags %q; it was cut short, not completed",
			multilineTruncatedFlag)
	}
}

// Log messages the shutdown tests below match on.
const (
	publishFailuresLog       = "Publishes failed during shutdown"
	outputsMissedDeadlineLog = "Outputs did not flush before the shutdown timeout"
	inputsAbortedLog         = "Inputs did not finish in time; aborting them"
	abortDroppedLog          = "Events dropped by the input abort"
)

const (
	// abortBacklog is far past what an unreachable Pub/Sub lets fling hold - a
	// thousand messages outstanding in the client plus a thousand in the output
	// channel - so the file worker is certain to be blocked when SIGTERM lands.
	abortBacklog = 5000
	// abortShutdownTimeout is the --shutdown-timeout the abort test runs with,
	// short so the test is quick.
	abortShutdownTimeout = 3 * time.Second
)

// TestShutdownAbortsStuckInputs points fling at a Pub/Sub that never answers, so
// every publish keeps retrying, flow control fills, and the file worker blocks
// handing events to its full output channel. On SIGTERM it can never deliver its
// file to EOF. It must be aborted at the input deadline - it is blocked on a
// channel send, so this is the case that proves the abort reaches it there - and
// fling must report what it dropped, still give the outputs their turn, and exit
// non-zero within the shutdown timeout.
//
// No emulator: an address nothing listens on is the outage.
func TestShutdownAbortsStuckInputs(t *testing.T) {
	const generator = "shutdown-abort"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	deadHost := fmt.Sprintf("127.0.0.1:%d", freePort(t))

	logPath := filepath.Join(dir, "backlog.log")
	backlog := make([]string, abortBacklog)
	for i := range backlog {
		backlog[i] = fmt.Sprintf("%s seq=%d", generator, i)
	}
	if err := os.WriteFile(logPath, []byte(strings.Join(backlog, "\n")+"\n"), 0644); err != nil {
		t.Fatalf("could not write %s: %v", logPath, err)
	}
	configPath := writeSingleFileConfig(t, dir, logPath, generator)

	fling := startFlingProcess(t, bin, configPath, deadHost, "--shutdown-timeout", abortShutdownTimeout.String())
	if !waitFor(tailReadyTimeout, func() bool { return followingFile(fling.out.String(), logPath) }) {
		t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
			logPath, tailReadyTimeout, lastLines(fling.out.String(), 40))
	}

	if err := fling.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("could not signal fling: %v", err)
	}
	exited, exitErr := fling.waitExit(shutdownExitTimeout)
	if !exited {
		t.Fatalf("fling had not exited %s after SIGTERM with --shutdown-timeout %s\nfling output (tail):\n%s",
			shutdownExitTimeout, abortShutdownTimeout, lastLines(fling.out.String(), 20))
	}

	output := fling.out.String()
	t.Logf("fling shutdown (tail):\n%s", lastLines(output, 4))
	var exitStatus *exec.ExitError
	if !errors.As(exitErr, &exitStatus) || exitStatus.ExitCode() != 1 {
		t.Errorf("fling exited with %v after aborting its inputs, want exit status 1\nfling output (tail):\n%s",
			exitErr, lastLines(output, 20))
	}
	if !strings.Contains(output, inputsAbortedLog) {
		t.Errorf("fling did not log %q\nfling output (tail):\n%s", inputsAbortedLog, lastLines(output, 20))
	}
	if !strings.Contains(output, abortDroppedLog) || strings.Contains(output, `"dropped_events":0`) {
		t.Errorf("fling did not log %q with a non-zero dropped_events\nfling output (tail):\n%s",
			abortDroppedLog, lastLines(output, 20))
	}
	// Pub/Sub never answers, so the outputs cannot flush either - but they must
	// have been given the chance, which reaching their deadline shows.
	if !strings.Contains(output, outputsMissedDeadlineLog) {
		t.Errorf("fling did not move on to flushing its outputs after the abort\nfling output (tail):\n%s",
			lastLines(output, 20))
	}
}

// TestShutdownReportsFailedPublishes deletes the topic out from under fling and
// then sends SIGTERM with a multi-line record still assembling. Only the
// shutdown flush can emit that record, so its publish is certain to happen during
// the drain, and NotFound is not retryable, so it fails at once. A supervisor
// must be able to tell that shutdown lost events: fling has to exit non-zero and
// say how many publishes failed.
func TestShutdownReportsFailedPublishes(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "shutdown-failed"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)
	defer stopReceiving()

	logPath := filepath.Join(dir, "multi.log")
	if err := os.WriteFile(logPath, nil, 0644); err != nil {
		t.Fatalf("could not create %s: %v", logPath, err)
	}
	configPath := filepath.Join(dir, "config.json")
	config := fmt.Sprintf(`{
  "input": {
    "files": [
      {
        "path": %q, "read_from_beginning": true, "outputs": ["test-output"],
        "multiline": {"start_pattern": "^START", "mode": "halt_before", "timeout_ms": %d},
        "injections": [{"field": "generator", "value": %q}]
      }
    ]
  },
  "output": {
    "pubsub": [{"name": "test-output", "project": %q, "topic": %q, "auth_file": ""}]
  }
}`, logPath, shutdownMultilineTimeoutMS, generator, integrationProject, integrationTopic)
	if err := os.WriteFile(configPath, []byte(config), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}

	fling := startFlingProcess(t, bin, configPath, host)
	if !waitFor(tailReadyTimeout, func() bool { return followingFile(fling.out.String(), logPath) }) {
		t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
			logPath, tailReadyTimeout, lastLines(fling.out.String(), 40))
	}

	// The second start line completes the first record, so it ships now and
	// proves the publish path works; the second record is left assembling.
	appendLines(t, logPath, "START shipped before the topic went away", "START left assembling")
	if !waitFor(messageWaitTimeout, func() bool { return got.counts()[generator] > 0 }) {
		t.Fatalf("first record never arrived within %s\nfling output (tail):\n%s",
			messageWaitTimeout, lastLines(fling.out.String(), 40))
	}

	ctx, cancel := context.WithTimeout(context.Background(), messageWaitTimeout)
	defer cancel()
	admin, err := pubsub.NewClient(ctx, integrationProject)
	if err != nil {
		t.Fatalf("could not create admin client: %v", err)
	}
	defer admin.Close()
	topicName := fmt.Sprintf("projects/%s/topics/%s", integrationProject, integrationTopic)
	if err := admin.TopicAdminClient.DeleteTopic(ctx, &pubsubpb.DeleteTopicRequest{Topic: topicName}); err != nil {
		t.Fatalf("could not delete topic %q: %v", topicName, err)
	}

	if err := fling.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("could not signal fling: %v", err)
	}
	exited, exitErr := fling.waitExit(shutdownExitTimeout)
	if !exited {
		t.Fatalf("fling had not exited %s after SIGTERM; a non-retryable failure must not be retried\n"+
			"fling output (tail):\n%s", shutdownExitTimeout, lastLines(fling.out.String(), 20))
	}

	output := fling.out.String()
	var exitStatus *exec.ExitError
	if !errors.As(exitErr, &exitStatus) || exitStatus.ExitCode() != 1 {
		t.Errorf("fling exited with %v after a publish failed during shutdown, want exit status 1\n"+
			"fling output (tail):\n%s", exitErr, lastLines(output, 20))
	}
	if !strings.Contains(output, publishFailuresLog) || !strings.Contains(output, `"failed_publishes":1`) {
		t.Errorf("fling did not log %q with failed_publishes 1\nfling output (tail):\n%s",
			publishFailuresLog, lastLines(output, 20))
	}
	if strings.Contains(output, outputsMissedDeadlineLog) {
		t.Errorf("outputs missed the shutdown deadline: NotFound was retried instead of failing at once\n"+
			"fling output (tail):\n%s", lastLines(output, 20))
	}
}

// --- Glob over rotated names -------------------------------------------------

// globCheckLog is what fling logs (at debug, which the suite runs at) each time
// a glob watcher rescans its pattern.
const globCheckLog = "Checking for new files in glob"

// TestGlobDoesNotRetailARotatedFile covers a glob broad enough to match the
// names a file is rotated to, such as app.log*. After app.log becomes
// app.log.1, the tail that was following it keeps draining app.log.1; the glob
// watcher must not start a second tail on it. With read_from_beginning that
// would ship the whole file again, and either way a late write would ship
// twice.
func TestGlobDoesNotRetailARotatedFile(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "glob-rotated"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)

	logPath := filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, nil, 0644); err != nil {
		t.Fatalf("could not create %s: %v", logPath, err)
	}

	configPath := filepath.Join(dir, "config.json")
	config := fmt.Sprintf(`{
  "input": {
    "files": [
      {
        "path": %q, "is_glob": true, "glob_interval": 1, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": %q}]
      }
    ]
  },
  "output": {
    "pubsub": [{"name": "test-output", "project": %q, "topic": %q, "auth_file": ""}]
  }
}`, logPath+"*", generator, integrationProject, integrationTopic)
	if err := os.WriteFile(configPath, []byte(config), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}

	flingOut := startFling(t, bin, configPath, host)
	if !waitFor(tailReadyTimeout, func() bool { return followingFile(flingOut.String(), logPath) }) {
		t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
			logPath, tailReadyTimeout, lastLines(flingOut.String(), 40))
	}

	var written []string
	write := func(file *os.File, text string) {
		t.Helper()
		if _, err := file.WriteString(text + "\n"); err != nil {
			t.Fatalf("write %q failed: %v", text, err)
		}
		written = append(written, text)
	}
	arrived := func(text string) bool {
		for _, msg := range got.forGenerator(generator) {
			if msg["message"] == text {
				return true
			}
		}
		return false
	}

	// The writer keeps its handle across the rotation, as an app that has not
	// reopened its log yet would.
	writer, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("could not open %s: %v", logPath, err)
	}
	defer writer.Close()

	for i := 0; i < 5; i++ {
		write(writer, fmt.Sprintf("%s before-rotation=%d", generator, i))
	}
	if !waitFor(messageWaitTimeout, func() bool { return arrived(written[len(written)-1]) }) {
		t.Fatalf("pre-rotation lines never arrived\nfling output (tail):\n%s", lastLines(flingOut.String(), 40))
	}

	rotated := logPath + ".1"
	if err := os.Rename(logPath, rotated); err != nil {
		t.Fatalf("could not rotate: %v", err)
	}
	if err := os.WriteFile(logPath, nil, 0644); err != nil {
		t.Fatalf("could not recreate %s: %v", logPath, err)
	}

	// Two rescans after the rename: the watcher has certainly seen app.log.1.
	checksBefore := strings.Count(flingOut.String(), globCheckLog)
	if !waitFor(globDiscoverTimeout, func() bool {
		return strings.Count(flingOut.String(), globCheckLog) >= checksBefore+2
	}) {
		t.Fatalf("glob watcher did not rescan twice within %s\nfling output (tail):\n%s",
			globDiscoverTimeout, lastLines(flingOut.String(), 40))
	}

	write(writer, fmt.Sprintf("%s late-to-rotated", generator))
	fresh, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("could not open new %s: %v", logPath, err)
	}
	write(fresh, fmt.Sprintf("%s after-rotation", generator))
	fresh.Close()

	if !waitFor(messageWaitTimeout, func() bool { return got.counts()[generator] >= len(written) }) {
		t.Fatalf("got %d of %d lines within %s\nfling output (tail):\n%s",
			got.counts()[generator], len(written), messageWaitTimeout, lastLines(flingOut.String(), 40))
	}
	time.Sleep(settleDelay)
	stopReceiving()

	seen := make(map[string]int, len(written))
	for _, msg := range got.forGenerator(generator) {
		text, _ := msg["message"].(string)
		seen[text]++
	}
	for _, text := range written {
		if seen[text] != 1 {
			t.Errorf("%q arrived %d times, want exactly once", text, seen[text])
		}
	}
	if len(seen) != len(written) {
		t.Errorf("got %d distinct lines, want %d", len(seen), len(written))
	}
}

// globShiftDrainWindow is the drain window TestGlobFollowsLogrotateShifts gives
// fling through its test-only FLING_TEST_TAIL_DRAIN_WINDOW, so a rotated file's
// drain ends within the test rather than after five minutes.
const globShiftDrainWindow = 5 * time.Second

// TestGlobFollowsLogrotateShifts covers logrotate's numbered scheme under an
// app.log* glob: on each rotation app.log.1 becomes app.log.2 and app.log
// becomes app.log.1, so every file turns up under name after name. app.log.1
// already exists at startup, so two workers are running when the first shift
// moves app.log's file to the name the other worker follows. Then a second
// shift, and a third once every rotated file's drain has ended, which moves
// already-shipped files to names the watcher has not seen. Every line must
// arrive exactly once: no worker may read a file a sibling holds or has
// shipped.
func TestGlobFollowsLogrotateShifts(t *testing.T) {
	launcher := requirePrereqs(t)
	t.Setenv("FLING_TEST_TAIL_DRAIN_WINDOW", globShiftDrainWindow.String())

	const generator = "glob-shift"
	dir := t.TempDir()
	bin := buildFling(t, dir)
	host, got, stopReceiving := startSubscriber(t, launcher)

	logPath := filepath.Join(dir, "app.log")
	numbered := func(n int) string { return fmt.Sprintf("%s.%d", logPath, n) }

	// Fixtures before fling starts; read_from_beginning ships them.
	var written []string
	fixture := func(path string, label string) {
		t.Helper()
		var body strings.Builder
		for i := 0; i < 3; i++ {
			text := fmt.Sprintf("%s %s=%d", generator, label, i)
			body.WriteString(text + "\n")
			written = append(written, text)
		}
		if err := os.WriteFile(path, []byte(body.String()), 0644); err != nil {
			t.Fatalf("could not write %s: %v", path, err)
		}
	}
	fixture(numbered(1), "pre-rotated")
	fixture(logPath, "pre-current")

	configPath := filepath.Join(dir, "config.json")
	config := fmt.Sprintf(`{
  "input": {
    "files": [
      {
        "path": %q, "is_glob": true, "glob_interval": 1, "read_from_beginning": true,
        "outputs": ["test-output"],
        "injections": [{"field": "generator", "value": %q}]
      }
    ]
  },
  "output": {
    "pubsub": [{"name": "test-output", "project": %q, "topic": %q, "auth_file": ""}]
  }
}`, logPath+"*", generator, integrationProject, integrationTopic)
	if err := os.WriteFile(configPath, []byte(config), 0644); err != nil {
		t.Fatalf("could not write config: %v", err)
	}

	flingOut := startFling(t, bin, configPath, host)
	for _, path := range []string{logPath, numbered(1)} {
		if !waitFor(tailReadyTimeout, func() bool { return followingFile(flingOut.String(), path) }) {
			t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
				path, tailReadyTimeout, lastLines(flingOut.String(), 40))
		}
	}

	waitAll := func(when string) {
		t.Helper()
		if !waitFor(messageWaitTimeout, func() bool { return got.counts()[generator] >= len(written) }) {
			t.Fatalf("%s: got %d of %d lines within %s\nfling output (tail):\n%s",
				when, got.counts()[generator], len(written), messageWaitTimeout, lastLines(flingOut.String(), 40))
		}
	}
	waitAll("before rotating")

	write := func(path, text string) {
		t.Helper()
		file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0644)
		if err != nil {
			t.Fatalf("could not open %s: %v", path, err)
		}
		defer file.Close()
		if _, err := file.WriteString(text + "\n"); err != nil {
			t.Fatalf("write %q failed: %v", text, err)
		}
		written = append(written, text)
	}

	// shift does what logrotate does, then waits two glob rescans, so the
	// watcher has certainly seen every new name.
	rotations := 1 // app.log.1 exists
	shift := func() {
		t.Helper()
		for n := rotations; n >= 1; n-- {
			if err := os.Rename(numbered(n), numbered(n+1)); err != nil {
				t.Fatalf("could not shift %s: %v", numbered(n), err)
			}
		}
		if err := os.Rename(logPath, numbered(1)); err != nil {
			t.Fatalf("could not rotate %s: %v", logPath, err)
		}
		if err := os.WriteFile(logPath, nil, 0644); err != nil {
			t.Fatalf("could not recreate %s: %v", logPath, err)
		}
		rotations++

		checksBefore := strings.Count(flingOut.String(), globCheckLog)
		if !waitFor(globDiscoverTimeout, func() bool {
			return strings.Count(flingOut.String(), globCheckLog) >= checksBefore+2
		}) {
			t.Fatalf("glob watcher did not rescan twice within %s\nfling output (tail):\n%s",
				globDiscoverTimeout, lastLines(flingOut.String(), 40))
		}
	}

	// A writer that has not reopened keeps appending to the old app.log, now
	// app.log.1 - the very name the second worker follows.
	lateWriter, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("could not open %s: %v", logPath, err)
	}
	defer lateWriter.Close()

	shift()
	if _, err := lateWriter.WriteString(generator + " late-after-shift-1\n"); err != nil {
		t.Fatalf("late write failed: %v", err)
	}
	written = append(written, generator+" late-after-shift-1")
	write(logPath, generator+" after-shift-1")
	waitAll("after the first shift")
	lateWriter.Close()

	shift()
	write(logPath, generator+" after-shift-2")
	waitAll("after the second shift")

	// Every rotated file so far - the original app.log.1, the original
	// app.log, and the app.log of the first shift - finishes draining and is
	// retired; only then is the third shift guaranteed to move shipped files.
	const finishedDraining = `"msg":"Finished draining rotated file"`
	if !waitFor(globShiftDrainWindow+globDiscoverTimeout, func() bool {
		return strings.Count(flingOut.String(), finishedDraining) >= 3
	}) {
		t.Fatalf("rotated files did not finish draining within %s\nfling output (tail):\n%s",
			globShiftDrainWindow+globDiscoverTimeout, lastLines(flingOut.String(), 40))
	}

	shift()
	write(logPath, generator+" after-shift-3")
	waitAll("after the third shift")
	time.Sleep(settleDelay)
	stopReceiving()

	seen := make(map[string]int, len(written))
	for _, msg := range got.forGenerator(generator) {
		text, _ := msg["message"].(string)
		seen[text]++
	}
	for _, text := range written {
		if seen[text] != 1 {
			t.Errorf("%q arrived %d times, want exactly once", text, seen[text])
		}
	}
	if len(seen) != len(written) {
		t.Errorf("got %d distinct lines, want %d", len(seen), len(written))
	}
}

// --- Pub/Sub outage ----------------------------------------------------------

const (
	// publishTimeoutDefault is how long the Pub/Sub client allows a publish,
	// retries included, unless told otherwise: PublishSettings.Timeout bounds
	// each bundle and the generated client puts gax.WithTimeout(60s) on the
	// RPC. Once an outage outlasted it, the old publisher failed every message
	// in flight, logged each, and flow control let the next thousand in to fail
	// the same way.
	publishTimeoutDefault = 60 * time.Second
	// outageHold is how long each outage scenario keeps a publish outstanding,
	// measured from a signal that one is: comfortably past
	// publishTimeoutDefault.
	outageHold = publishTimeoutDefault + 15*time.Second
	// connLossHold is the same for the connection-loss scenario, with a smaller
	// margin: that outage ends only at a dial fling makes after it, and gRPC's
	// reconnect backoff - about 70s and 115s in for the dials either side of
	// it - turns every second of margin into up to a minute more test.
	connLossHold = publishTimeoutDefault + 5*time.Second
	// outageLines is written during the outage: past the 1000 messages flow
	// control holds plus the 1000-event output channel, so the tailer is blocked
	// and the rest waits in the file.
	outageLines = 3000
	// outageSignalTimeout bounds the wait for fling to show it is trying to
	// publish once the backlog is written.
	outageSignalTimeout = 30 * time.Second
	// outageRecoveryTimeout bounds the wait for the backlog to arrive once the
	// outage ends. After connection failures gRPC backs off reconnecting by up
	// to 120s (plus jitter) between attempts, so this is longer than
	// messageWaitTimeout.
	outageRecoveryTimeout = 3 * time.Minute
)

// outageProxy - a TCP proxy between fling and the emulator, counting what
// passes so a test can see fling's traffic rather than infer it from time.
// While down it closes every connection it accepts at once, and on going down
// it cuts every connection it was forwarding: the client sees each attempt fail
// and must retry on a new connection, which is what losing Pub/Sub looks like
// from the client, unlike a frozen server whose connections stay open.
type outageProxy struct {
	host     string
	upstream string
	listener net.Listener

	mu    sync.Mutex
	down  bool
	conns map[net.Conn]struct{}
	// forwarded counts connections passed through to the emulator.
	forwarded int
	// refused records when each connection accepted while down was closed.
	refused []time.Time
	// upstreamBytes counts bytes fling sent towards the emulator.
	upstreamBytes int64
}

// startOutageProxy listens on a free local port and forwards to upstream until
// the test ends.
func startOutageProxy(t *testing.T, upstream string) *outageProxy {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("could not listen for the outage proxy: %v", err)
	}
	p := &outageProxy{
		host:     listener.Addr().String(),
		upstream: upstream,
		listener: listener,
		conns:    make(map[net.Conn]struct{}),
	}

	acceptDone := make(chan struct{})
	go func() {
		defer close(acceptDone)
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			p.handle(conn)
		}
	}()

	t.Cleanup(func() {
		listener.Close()
		<-acceptDone
		p.mu.Lock()
		defer p.mu.Unlock()
		for conn := range p.conns {
			conn.Close()
		}
	})

	return p
}

func (p *outageProxy) handle(client net.Conn) {
	p.mu.Lock()
	if p.down {
		p.refused = append(p.refused, time.Now())
		p.mu.Unlock()
		client.Close()

		return
	}
	p.forwarded++
	p.mu.Unlock()

	server, err := net.Dial("tcp", p.upstream)
	if err != nil {
		client.Close()

		return
	}

	p.mu.Lock()
	if p.down {
		// Went down while dialling: this connection must not get through.
		p.mu.Unlock()
		client.Close()
		server.Close()

		return
	}
	p.conns[client] = struct{}{}
	p.conns[server] = struct{}{}
	p.mu.Unlock()

	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			client.Close()
			server.Close()
			p.mu.Lock()
			delete(p.conns, client)
			delete(p.conns, server)
			p.mu.Unlock()
		})
	}
	go func() {
		defer closeBoth()
		buf := make([]byte, 32*1024)
		for {
			n, err := client.Read(buf)
			if n > 0 {
				p.mu.Lock()
				p.upstreamBytes += int64(n)
				p.mu.Unlock()
				if _, werr := server.Write(buf[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer closeBoth()
		_, _ = io.Copy(client, server)
	}()
}

// setDown starts or ends the outage. Starting it cuts every connection being
// forwarded.
func (p *outageProxy) setDown(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		for conn := range p.conns {
			conn.Close()
		}
	}
}

func (p *outageProxy) forwardedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.forwarded
}

// refusedTimes - when each connection accepted during the outage was closed
func (p *outageProxy) refusedTimes() []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]time.Time(nil), p.refused...)
}

func (p *outageProxy) upstreamByteCount() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.upstreamBytes
}

// publishedCount - publishes fling has seen acknowledged. It runs with -d, which
// logs each one as it settles.
func publishedCount(output string) int {
	return strings.Count(output, `"msg":"Published Message"`)
}

// outageBacklog - the lines written during an outage
func outageBacklog(generator string) []string {
	backlog := make([]string, outageLines)
	for i := range backlog {
		backlog[i] = fmt.Sprintf("%s seq=%d", generator, i)
	}
	return backlog
}

// assertDeliveredOnce fails for every line of want that did not arrive exactly
// once.
func assertDeliveredOnce(t *testing.T, got *collector, generator string, want []string) {
	t.Helper()

	seen := make(map[string]int, len(want))
	for _, msg := range got.forGenerator(generator) {
		text, _ := msg["message"].(string)
		seen[text]++
	}
	var missing, duplicated int
	for _, text := range want {
		switch seen[text] {
		case 0:
			missing++
		case 1:
		default:
			duplicated++
		}
	}
	if missing > 0 || duplicated > 0 {
		t.Errorf("%d missing and %d duplicated of %d lines across the outage", missing, duplicated, len(want))
	}
}

// startOutageScenario starts fling on an empty file, publishing to host, and
// waits until a first line has been published and acknowledged, so the outage
// that follows begins with nothing in flight.
func startOutageScenario(t *testing.T, generator, host string, got *collector) (logPath string, flingOut *safeBuffer) {
	t.Helper()

	dir := t.TempDir()
	bin := buildFling(t, dir)

	logPath = filepath.Join(dir, "app.log")
	if err := os.WriteFile(logPath, nil, 0644); err != nil {
		t.Fatalf("could not create %s: %v", logPath, err)
	}
	configPath := writeSingleFileConfig(t, dir, logPath, generator)

	flingOut = startFling(t, bin, configPath, host)
	if !waitFor(tailReadyTimeout, func() bool { return followingFile(flingOut.String(), logPath) }) {
		t.Fatalf("fling never reported following %s within %s\nfling output (tail):\n%s",
			logPath, tailReadyTimeout, lastLines(flingOut.String(), 40))
	}

	// Publishing works before the outage, and fling has had both its startup
	// message and this line acknowledged: nothing is in flight.
	appendLines(t, logPath, generator+" before")
	if !waitFor(messageWaitTimeout, func() bool {
		return got.counts()[generator] == 1 && publishedCount(flingOut.String()) >= 2
	}) {
		t.Fatalf("first line not delivered and acknowledged within %s: %d arrived, %d acknowledged to fling\n"+
			"fling output (tail):\n%s",
			messageWaitTimeout, got.counts()[generator], publishedCount(flingOut.String()),
			lastLines(flingOut.String(), 40))
	}

	return logPath, flingOut
}

// awaitBacklog waits for the line before the outage plus the backlog to arrive,
// then checks each arrived exactly once and that fling never gave up on one.
func awaitBacklog(t *testing.T, got *collector, stopReceiving func(), flingOut *safeBuffer, generator string, backlog []string) {
	t.Helper()

	want := append([]string{generator + " before"}, backlog...)
	if !waitFor(outageRecoveryTimeout, func() bool { return got.counts()[generator] >= len(want) }) {
		t.Fatalf("got %d of %d lines within %s of the outage ending; fling dropped what it could not publish\n"+
			"fling output (tail):\n%s",
			got.counts()[generator], len(want), outageRecoveryTimeout, lastLines(flingOut.String(), 20))
	}
	time.Sleep(settleDelay)
	stopReceiving()

	assertDeliveredOnce(t, got, generator, want)
	if strings.Contains(flingOut.String(), "Failed to publish message") {
		t.Errorf("fling logged a failed publish during the outage; it should have kept retrying\nfling output (tail):\n%s",
			lastLines(flingOut.String(), 20))
	}
}

// TestPubSubOutageLosesNothing freezes the emulator with SIGSTOP while fling has
// a backlog. The connection stays open and the kernel keeps accepting what fling
// writes, so a Publish sent during the freeze simply hangs: no error, no retry,
// no reconnect - TestPubSubConnectionLossLosesNothing covers those. What this
// covers is a single RPC outstanding past the client's default 60s publish
// timeout, which used to fail it and every message it carried.
//
// fling reaches the emulator through outageProxy, here only forwarding, so the
// bytes fling sends after the freeze show that a Publish really was written to
// the frozen server; the freeze is then held for outageHold from that moment.
// Every line must arrive exactly once: the freeze loses no request and no
// response, it only delays them.
func TestPubSubOutageLosesNothing(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "outage"
	emu, got, stopReceiving := startSubscriberWithEmulator(t, launcher)
	// If the test fails mid-outage, let the emulator answer so cleanup is quick.
	t.Cleanup(func() { _ = syscall.Kill(-emu.pgid, syscall.SIGCONT) })
	proxy := startOutageProxy(t, emu.host)

	logPath, flingOut := startOutageScenario(t, generator, proxy.host, got)

	emu.signal(t, syscall.SIGSTOP)
	bytesAtFreeze := proxy.upstreamByteCount()

	backlog := outageBacklog(generator)
	appendLines(t, logPath, backlog...)

	// A Publish carrying backlog lines is kilobytes; nothing else fling sends
	// on an idle connection comes close.
	const publishBytes = 1024
	if !waitFor(outageSignalTimeout, func() bool {
		return proxy.upstreamByteCount()-bytesAtFreeze >= publishBytes
	}) {
		t.Fatalf("fling sent %d bytes towards the frozen emulator within %s of the backlog, want a Publish (>= %d)\n"+
			"fling output (tail):\n%s",
			proxy.upstreamByteCount()-bytesAtFreeze, outageSignalTimeout, publishBytes,
			lastLines(flingOut.String(), 20))
	}

	// A Publish is outstanding against a server that cannot answer. Holding
	// that for outageHold is the scenario itself, so this one wait is a fixed
	// duration; it watches for the failure it exists to catch meanwhile.
	if waitFor(outageHold, func() bool { return strings.Contains(flingOut.String(), "Failed to publish message") }) {
		t.Fatalf("fling gave up on a publish while the emulator was frozen\nfling output (tail):\n%s",
			lastLines(flingOut.String(), 20))
	}
	emu.signal(t, syscall.SIGCONT)

	awaitBacklog(t, got, stopReceiving, flingOut, generator, backlog)
}

// TestPubSubConnectionLossLosesNothing takes Pub/Sub away outright: outageProxy
// cuts fling's connection and closes every new one, so each Publish fails
// Unavailable and fling has to retry, reconnecting, until the proxy forwards
// again - which it does only after fling has been retrying past the client's
// default 60s publish timeout. The proxy's own count of refused connections is
// the evidence fling was still trying throughout.
//
// Every line must arrive, and exactly once. Pub/Sub is at-least-once, but this
// scenario gives a duplicate no legitimate way in: the outage starts only once
// every publish fling had made was acknowledged to it, so no request is in
// flight when connections are cut; during the outage no connection reaches the
// emulator, so no request is processed whose response is then lost; and after
// it, attempts carry no deadline, so none is abandoned and retried after the
// emulator took it. A duplicate here is fling republishing something that had
// already succeeded.
func TestPubSubConnectionLossLosesNothing(t *testing.T) {
	launcher := requirePrereqs(t)

	const generator = "connloss"
	emu, got, stopReceiving := startSubscriberWithEmulator(t, launcher)
	proxy := startOutageProxy(t, emu.host)

	logPath, flingOut := startOutageScenario(t, generator, proxy.host, got)
	if proxy.forwardedCount() == 0 {
		t.Fatal("a line arrived but no connection went through the proxy; fling is not publishing through it")
	}

	proxy.setDown(true)
	backlog := outageBacklog(generator)
	appendLines(t, logPath, backlog...)

	// fling notices: the backlog's publishes find no connection and it dials
	// again.
	if !waitFor(outageSignalTimeout, func() bool { return len(proxy.refusedTimes()) > 0 }) {
		t.Fatalf("fling made no connection attempt within %s of the backlog being written during the outage\n"+
			"fling output (tail):\n%s",
			outageSignalTimeout, lastLines(flingOut.String(), 20))
	}
	// The outage clock. What it measures is the time since fling's first
	// refused dial after the backlog was written - not the age of any one
	// Publish RPC, which the test cannot see from outside. The two are tied,
	// though, in the direction that matters: that dial happens only because a
	// publish of the backlog found the connection gone, so the oldest batch
	// fling is publishing began no later than it. Holding the outage
	// connLossHold past firstAttempt therefore holds that batch's publish at
	// least that long, past the client's default 60s timeout. The red check
	// bears this out: with newPublisher's PublishSettings.Timeout = 0 removed,
	// this test fails with "Failed to publish message" at about 60s on this
	// clock. That is what makes it a regression test for the fix, even though
	// the clock is not the RPC's own.
	firstAttempt := proxy.refusedTimes()[0]

	// Hold the outage until fling is seen still dialling connLossHold after its
	// first failed attempt - past the point the default timeout gave up. gRPC
	// backs off up to 120s between attempts, so allow two of those beyond it.
	// Watch for the failure the scenario exists to catch meanwhile.
	holdBound := connLossHold + 2*120*time.Second
	stillTrying := func() bool {
		times := proxy.refusedTimes()
		return times[len(times)-1].Sub(firstAttempt) >= connLossHold
	}
	failed := func() bool { return strings.Contains(flingOut.String(), "Failed to publish message") }
	if !waitFor(holdBound, func() bool { return failed() || stillTrying() }) {
		t.Fatalf("fling made no connection attempt %s or more after its first one (%d attempts in %s); it stopped retrying\n"+
			"fling output (tail):\n%s",
			connLossHold, len(proxy.refusedTimes()), holdBound, lastLines(flingOut.String(), 20))
	}
	if failed() {
		t.Fatalf("fling gave up on a publish %s into the outage\nfling output (tail):\n%s",
			time.Since(firstAttempt).Round(time.Second), lastLines(flingOut.String(), 20))
	}
	if n := got.counts()[generator]; n != 1 {
		t.Fatalf("%d lines arrived during the outage, want only the 1 from before it; the proxy let traffic through", n)
	}
	t.Logf("fling dialled %d times over %s of outage", len(proxy.refusedTimes()),
		time.Since(firstAttempt).Round(time.Second))

	proxy.setDown(false)

	awaitBacklog(t, got, stopReceiving, flingOut, generator, backlog)
}
