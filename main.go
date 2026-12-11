package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"cloud.google.com/go/pubsub/v2"
	vkit "cloud.google.com/go/pubsub/v2/apiv1"
	"github.com/alecthomas/kingpin/v2"
	gax "github.com/googleapis/gax-go/v2"
	log "github.com/sirupsen/logrus"
	"google.golang.org/api/option"
)

var (
	configFile      = kingpin.Flag("config", "Configuration file").Required().Short('c').String()
	debugFlag       = kingpin.Flag("debug", "Enable Debug Logging").Short('d').Bool()
	inotifyFlag     = kingpin.Flag("inotify", "Deprecated and ignored: files are always polled").Short('i').Bool()
	shutdownTimeout = kingpin.Flag("shutdown-timeout",
		"How long to spend shipping what is already written after SIGTERM or SIGINT before exiting").
		Default("10s").Duration()
	version = "master" //overridden by build system, master as default
)

/*
Todo:
- lots of error handling
- config param defaults
*/

// FlingEvent - struct to hold events and any further tracking fields needed
// (that won't follow the event out of fling)
type FlingEvent struct {
	UniqueID string
	JSON     map[string]interface{}
}

// FlingConfig - top level structure of json config file
type FlingConfig struct {
	Input     FlingInput      `json:"input"`
	Files     []FlingInFile   `json:"files"`
	Rotations []FlingRotation `json:"rotations"`
	Output    FlingOutput     `json:"output"`
}

// FlingInput - map of input type arrays
type FlingInput struct {
	PubSubs []FlingInPubSub `json:"pubsub"`
	Files   []FlingInFile   `json:"files"`
}

// FlingInPubSub - pub/sub input type
type FlingInPubSub struct {
	AuthFile     string           `json:"auth_file,omitempty"`
	Project      string           `json:"project"`
	Subscription string           `json:"subscription"`
	Outputs      []string         `json:"outputs"`
	Injections   []FlingInjection `json:"injections"`
}

// FlingRotation - sets of files to rotate and the commands to run afterwards
type FlingRotation struct {
	Files          []string `json:"files"`
	RotateCommand  string   `json:"rotate_command"`
	RotateInterval int      `json:"rotate_interval"`
}

// FlingOutput - map of output types
type FlingOutput struct {
	PubSubs    []FlingOutPubSub   `json:"pubsub"`
	Loggers    []FlingOutLogger   `json:"logger"`
	Elastics   []FlingOutElastic  `json:"elasticsearch"`
	BigQueries []FlingOutBigQuery `json:"bigquery"`
}

// FlingOutBigQuery - Big query output config
type FlingOutBigQuery struct {
	Name         string `json:"name"`
	ProjectID    string `json:"project_id"`
	BatchSize    int    `json:"batch_size,omitempty"`
	BatchTimeout int    `json:"batch_timeout,omitempty"`
}

// FlingOutElastic - Elastic output config
type FlingOutElastic struct {
	Name     string               `json:"name"`
	Index    string               `json:"index_pattern"`
	Hosts    []string             `json:"hosts"`
	Template FlingElasticTemplate `json:"template"`
}

// FlingElasticTemplate - information on managing an elasticsearch indexing template
type FlingElasticTemplate struct {
	Name      string `json:"name"`
	Manage    bool   `json:"manage"`
	Overwrite bool   `json:"overwrite"`
	Path      string `json:"path"`
}

// FlingOutPubSub - A log output destination
type FlingOutPubSub struct {
	Name     string `json:"name"`
	Project  string `json:"project"`
	Topic    string `json:"topic"`
	AuthFile string `json:"auth_file"`
}

// FlingOutLogger - Send messages to the logger library
// FIXME add level and injections
type FlingOutLogger struct {
	Name      string `json:"name"`
	IsEnabled bool   `json:"is_enabled"`
}

// FlingInFile - instance of a file to monitor
type FlingInFile struct {
	Path              string           `json:"path"`
	IsJSON            bool             `json:"is_json"`
	IsGlob            bool             `json:"is_glob"`
	GlobInterval      int              `json:"glob_interval"`
	ReadFromBeginning bool             `json:"read_from_beginning"`
	Outputs           []string         `json:"outputs"`
	Injections        []FlingInjection `json:"injections"`
	Multiline         *FlingMultiline  `json:"multiline,omitempty"`
	MaxLineBytes      int              `json:"max_line_bytes,omitempty"`
}

// FlingMultiline - joins log records that span several physical lines into one
// event. Omit it to keep the default one-line-per-event behaviour.
type FlingMultiline struct {
	StartPattern     string `json:"start_pattern"`
	ConditionPattern string `json:"condition_pattern,omitempty"`
	Mode             string `json:"mode"`
	TimeoutMS        int    `json:"timeout_ms"`
	MaxLines         int    `json:"max_lines,omitempty"`
	MaxBytes         int    `json:"max_bytes,omitempty"`
}

// Multiline modes, matching Vector's file source so a pattern can be moved
// between the two without reinterpretation.
const (
	// multilineModeContinueThrough - consecutive lines matching ConditionPattern
	// belong to the record (indented stack traces).
	multilineModeContinueThrough = "continue_through"
	// multilineModeContinuePast - a line matching ConditionPattern means the
	// *next* line belongs to the record (trailing backslash continuations).
	multilineModeContinuePast = "continue_past"
	// multilineModeHaltBefore - the record ends before the next line matching
	// ConditionPattern (timestamp-prefixed logs).
	multilineModeHaltBefore = "halt_before"
	// multilineModeHaltWith - the record ends with the first line matching
	// ConditionPattern, inclusive.
	multilineModeHaltWith = "halt_with"
)

const (
	// multilineTruncatedFlag is added to ECS log.flags when a record is cut short
	// by MaxLines or MaxBytes, so a partial record is never mistaken for a whole one.
	multilineTruncatedFlag = "multiline_truncated"
	// multilineOversizedFlag is added instead when a single physical line met
	// MaxBytes on its own. That record is whole - nothing was cut from it - so
	// calling it truncated would be the inverse mistake, but it is still larger
	// than MaxBytes was set to allow.
	multilineOversizedFlag = "multiline_oversized_line"

	lineTruncatedFlag = "line_truncated"

	defaultMultilineMaxLines = 500
	defaultMultilineMaxBytes = 262144

	// Bounds on how often an assembling record is checked for going idle. The
	// floor bounds wake-up cost, so a timeout below twice the floor is checked
	// less often than half of itself and a record can wait timeout + floor.
	minFlushCheckInterval = 50 * time.Millisecond
	maxFlushCheckInterval = 250 * time.Millisecond

	// Bounds on messages handed to the Pub/Sub client but not yet acknowledged.
	// Past either, publishing blocks until earlier messages settle. The byte
	// bound matters for multiline sources, whose records run to max_bytes.
	pubSubMaxOutstandingMessages = 1000
	pubSubMaxOutstandingBytes    = 64 << 20
)

// FlingInjection - fields to add to the log line
type FlingInjection struct {
	Field    string `json:"field"`
	Value    string `json:"value"`
	ENVValue string `json:"env_value"`
	Hostname bool   `json:"hostname"`
}

func init() {
	log.SetFormatter(&log.JSONFormatter{})
	log.SetOutput(os.Stdout)
	log.SetLevel(log.InfoLevel)
}

func main() {
	log.Info("Initalizing")
	//Parse command line params
	kingpin.Version(version)
	kingpin.Parse()

	if *debugFlag {
		log.SetLevel(log.DebugLevel)
	}

	if *inotifyFlag {
		log.Warn("-i/--inotify is deprecated and ignored: files are always polled")
	}

	var config, err = loadConfig(*configFile)
	if err != nil {
		log.WithFields(log.Fields{
			"error": err,
		}).Fatal("Couldn't load config")
		os.Exit(-1)
	}

	if validateErr := validateConfig(config); validateErr != nil {
		log.WithFields(log.Fields{
			"error": validateErr,
		}).Fatal("Invalid config")
		os.Exit(-1)
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stopSignals()
	life := newLifecycle(ctx)

	//start up go routines for any outputs
	outputChannels := handleOutputs(config.Output, life)

	//start up go routines for any rotations requested
	handleRotations(config.Rotations)

	//setup handlers for all of the files to be watched
	handleInputs(config.Input, outputChannels, life)

	<-ctx.Done()
	// Restore default signal handling, so a second signal kills fling at once
	// if the drain below is taking too long for whoever is waiting.
	stopSignals()

	if !life.shutdown(outputChannels, *shutdownTimeout) {
		os.Exit(1)
	}
	log.Info("Shutdown complete")
}

// lifecycle - what shutdown needs to stop fling in order. Inputs are told to
// finish when shutdown closes finish, and aborted if they miss their deadline;
// outputs run until their channels are closed, which can only happen once every
// input has stopped sending to them.
type lifecycle struct {
	// ctx is done once the signal arrives. It stops new work from starting -
	// a glob input stops looking for files - but inputs do not finish on it.
	ctx     context.Context
	inputs  sync.WaitGroup
	outputs sync.WaitGroup

	// finish is closed by shutdown, once it has sampled the failure baseline,
	// to have every input deliver what is written and return. Were inputs to
	// finish on ctx instead, one could flush its last record and have the
	// publish fail before shutdown sampled the baseline, and the loss would go
	// unreported in the exit status.
	finish chan struct{}

	// abort is closed when inputs miss their share of the shutdown timeout.
	// File workers then stop waiting on full output channels, stop their
	// tailers, and exit, so the outputs still get their turn to flush.
	abort chan struct{}
	// dropped counts event deliveries abandoned because of the abort, one per
	// output an event was bound for.
	dropped atomic.Int64

	// publishFailures counts publishes that failed for good, across every
	// Pub/Sub output, for the life of the process.
	publishFailures atomic.Int64
}

func newLifecycle(ctx context.Context) *lifecycle {
	return &lifecycle{ctx: ctx, finish: make(chan struct{}), abort: make(chan struct{})}
}

// router - what file inputs hand their events to
func (l *lifecycle) router(channels map[string]interface{}) *router {
	return &router{channels: channels, abort: l.abort, dropped: &l.dropped}
}

// maxOutputGrace caps how much of the shutdown timeout is held back from the
// inputs, so the outputs have time to flush what they did deliver.
const maxOutputGrace = 2 * time.Second

// outputGrace - the part of the shutdown timeout reserved for outputs: a quarter
// of it, at most maxOutputGrace.
func outputGrace(timeout time.Duration) time.Duration {
	if grace := timeout / 4; grace < maxOutputGrace {
		return grace
	}

	return maxOutputGrace
}

// shutdown ships what is already written and exits the workers in order: every
// input delivers its files to EOF and flushes assembling records, then each
// output drains its channel and flushes its client. Inputs get the timeout less
// outputGrace; one still delivering then is aborted, and what it drops is
// counted, so that events already queued from healthy inputs are still flushed.
// It reports whether everything finished within timeout with nothing lost along
// the way.
func (l *lifecycle) shutdown(outputChannels map[string]interface{}, timeout time.Duration) bool {
	log.WithFields(log.Fields{"timeout": timeout}).Info("Shutting down: shipping what is already written")
	deadline, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	inputDeadline, cancelInputs := context.WithTimeout(deadline, timeout-outputGrace(timeout))
	defer cancelInputs()
	// Sampled before the inputs are released, so that everything they publish
	// from here on - every record flushed on shutdown included - is counted as
	// lost if it fails.
	failuresBefore := l.publishFailures.Load()
	close(l.finish)
	clean := true

	if !waitOrDone(&l.inputs, inputDeadline.Done()) {
		clean = false
		log.WithFields(log.Fields{
			"timeout":      timeout,
			"output_grace": outputGrace(timeout),
		}).Error("Inputs did not finish in time; aborting them")
		close(l.abort)

		// An aborted input exits without waiting on anything, so this is quick;
		// but until it has, it may still send, and the channels must stay open.
		if !waitOrDone(&l.inputs, deadline.Done()) {
			log.WithFields(log.Fields{"timeout": timeout}).Error("Inputs did not stop after the abort; queued events are lost")

			return false
		}

		log.WithFields(log.Fields{
			"dropped_events": l.dropped.Load(),
		}).Error("Events dropped by the input abort; lines not yet read from the files are lost too and not counted")
	}

	for _, channel := range outputChannels {
		if c, ok := channel.(chan FlingEvent); ok {
			close(c)
		}
	}

	if !waitOrDone(&l.outputs, deadline.Done()) {
		log.WithFields(log.Fields{"timeout": timeout}).Error("Outputs did not flush before the shutdown timeout; queued events are lost")

		return false
	}

	// Every output has finished, so every publish has settled and the count is
	// final. Failures from before the signal were logged as they happened.
	total := l.publishFailures.Load()
	if failed := total - failuresBefore; failed > 0 {
		log.WithFields(log.Fields{
			"failed_publishes":       failed,
			"failed_publishes_total": total,
		}).Error("Publishes failed during shutdown; those events are lost")

		return false
	}

	return clean
}

// waitOrDone reports whether wg finished before stop was closed
func waitOrDone(wg *sync.WaitGroup, stop <-chan struct{}) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-stop:
		return false
	}
}

// router - hands a file input's events to the outputs it names. Until abort is
// closed it waits on a full output channel, which is how a slow output pushes
// back on the tail; after, it stops delivering and counts what it drops.
type router struct {
	channels map[string]interface{}
	// abort may be nil, which never fires.
	abort   <-chan struct{}
	dropped *atomic.Int64
	// sending - if set, called by send before it offers an event. Only tests
	// set it, before the router is used.
	sending func()
}

// aborted reports whether the abort has fired
func (r *router) aborted() bool {
	select {
	case <-r.abort:
		return true
	default:
		return false
	}
}

func (r *router) send(channel chan FlingEvent, event FlingEvent) {
	if r.sending != nil {
		r.sending()
	}

	// Checked on its own first: a channel with room would otherwise win the
	// select below half the time, and an aborted input is meant to stop.
	if r.aborted() {
		r.drop()

		return
	}

	select {
	case channel <- event:
	case <-r.abort:
		r.drop()
	}
}

func (r *router) drop() {
	if r.dropped != nil {
		r.dropped.Add(1)
	}
}

func loadConfig(path string) (FlingConfig, error) {
	var config FlingConfig
	configString, readError := os.ReadFile(path)

	if readError != nil {
		return config, readError
	}

	parseError := json.Unmarshal(configString, &config)

	return config, parseError
}

// maxLineBytesLimit - the largest line cap an input may set, through
// max_line_bytes or multiline's max_bytes: the tailer's default cap, 960 KiB.
// It bounds the raw line, sized so an ordinary line's event fits a default 1 MiB
// NATS message. It does not bound the encoded event: escaping can grow it, and a
// multiline record can overshoot max_bytes by one line. Outputs with a hard
// limit check the encoded size themselves.
const maxLineBytesLimit = tailMaxLine

// validateConfig - fail at startup on config that would otherwise fail later: a
// bad multiline block on every line, duplicate output names at shutdown
func validateConfig(config FlingConfig) error {
	if err := validateOutputNames(config.Output); err != nil {
		return err
	}

	files := append(append([]FlingInFile{}, config.Input.Files...), config.Files...)

	for _, file := range files {
		if file.MaxLineBytes < 0 {
			return fmt.Errorf("input file %q: max_line_bytes must not be negative", file.Path)
		}
		if file.MaxLineBytes > maxLineBytesLimit {
			return fmt.Errorf("input file %q: max_line_bytes %d is above %d (960 KiB): the most a line may be is 960 KiB, sized to fit a default 1 MiB NATS message",
				file.Path, file.MaxLineBytes, maxLineBytesLimit)
		}
		if file.Multiline == nil {
			continue
		}
		if file.MaxLineBytes != 0 {
			return fmt.Errorf("input file %q: max_line_bytes cannot be combined with multiline; multiline's max_bytes is the line limit for that input", file.Path)
		}
		// max_bytes is this input's line cap, so it is bounded the same way.
		if file.Multiline.MaxBytes > maxLineBytesLimit {
			return fmt.Errorf("input file %q: multiline max_bytes %d is above %d (960 KiB): the most a line may be is 960 KiB, sized to fit a default 1 MiB NATS message",
				file.Path, file.Multiline.MaxBytes, maxLineBytesLimit)
		}

		if _, err := newMultilineAggregator(*file.Multiline); err != nil {
			return fmt.Errorf("input file %q: multiline: %w", file.Path, err)
		}
	}

	return nil
}

// validateOutputNames - inputs address outputs by name across every output type,
// so a name may be declared once. Each declaration starts a worker, but the
// channel map keeps one per name; the other worker's channel is never closed and
// shutdown waits on it until the deadline.
func validateOutputNames(output FlingOutput) error {
	type declared struct{ kind, name string }

	var outputs []declared
	for _, o := range output.PubSubs {
		outputs = append(outputs, declared{"pubsub", o.Name})
	}
	for _, o := range output.Loggers {
		outputs = append(outputs, declared{"logger", o.Name})
	}
	for _, o := range output.Elastics {
		outputs = append(outputs, declared{"elasticsearch", o.Name})
	}
	for _, o := range output.BigQueries {
		outputs = append(outputs, declared{"bigquery", o.Name})
	}

	firstKind := make(map[string]string, len(outputs))
	for _, o := range outputs {
		if kind, seen := firstKind[o.name]; seen {
			return fmt.Errorf("output name %q is declared more than once (as %s and as %s); output names must be unique across all output types",
				o.name, kind, o.kind)
		}
		firstKind[o.name] = o.kind
	}

	return nil
}

func handleInputs(input FlingInput, outputChannels map[string]interface{}, life *lifecycle) {
	handleInFiles(input.Files, life.router(outputChannels), life)
	//handleInPubSub(input.PubSubs, outputChannels)
}

func handleOutputs(outputs FlingOutput, life *lifecycle) map[string]interface{} {
	var channels map[string]interface{}
	channels = make(map[string]interface{})

	for k, v := range handleOutPubSubs(outputs.PubSubs, life) {
		channels[k] = v
	}

	for k, v := range handleOutLoggers(outputs.Loggers, life) {
		channels[k] = v
	}
	/*
		for k, v := range handleOutElastics(outputs.Elastics) {
			channels[k] = v
		}

		for k, v := range handleOutBigQuery(outputs.BigQueries) {
			channels[k] = v
		}
	*/

	return channels
}

func handleOutBigQuery(outputs []FlingOutBigQuery) map[string]interface{} {
	var channels map[string]interface{}
	channels = make(map[string]interface{})

	for _, output := range outputs {
		if output.BatchSize == 0 {
			log.WithFields(log.Fields{
				"OutputName": output.Name,
			}).Debug("BigQuery BatchSize not set, applying default of 500")
			output.BatchSize = 500
		}
		if output.BatchTimeout == 0 {
			log.WithFields(log.Fields{
				"OutputName": output.Name,
			}).Debug("BigQuery BatchTimeout not set, applying default of 30 seconds")
			output.BatchTimeout = 30
		}
		//FIXME add error checking to projectID etc...
		channels[output.Name] = make(chan FlingEvent, 1000)
		go outputBigQueryWorker(output, channels[output.Name].(chan FlingEvent))
	}

	return channels
}

func outputBigQueryWorker(output FlingOutBigQuery, channel chan FlingEvent) {
	var batch []FlingEvent
	flush := make(chan bool, 1)

	var timeout = time.Duration(output.BatchTimeout) * time.Second
	timer := time.NewTimer(timeout)
	/*
		ctx := context.Background()

		client, err := bigquery.NewClient(ctx, output.ProjectID)
		if err != nil {
			log.WithFields(log.Fields{
				"OutputName": output.Name,
			}).Fatal(fmt.Sprintf("Failed to create client: %v", err))

			return
		}
	*/

	for {
		select {
		case event := <-channel:
			log.WithFields(log.Fields{
				"OutputName": output.Name,
				"UniqueID":   event.UniqueID,
			}).Debug(fmt.Sprintf("outputBigQueryWorker appending %s", event.JSON))

			batch = append(batch, event)

			if len(batch) == output.BatchSize {
				log.WithFields(log.Fields{
					"OutputName": output.Name,
				}).Debug("batch size reached, flushing")
				flush <- true
			}
		case <-flush:
			if len(batch) > 0 {
				log.WithFields(log.Fields{
					"OutputName": output.Name,
				}).Debug("batch complete")

				//FIXME: Add the code to actually send stuff to BQ

				batch = nil
				timer.Reset(timeout)
			}
		case <-timer.C:
			log.WithFields(log.Fields{
				"OutputName": output.Name,
			}).Debug("timer exceeded")

			flush <- true
		}
	}
}

func handleOutLoggers(outputs []FlingOutLogger, life *lifecycle) map[string]interface{} {
	var channels map[string]interface{}
	channels = make(map[string]interface{})

	for _, output := range outputs {
		channels[output.Name] = make(chan FlingEvent, 1000)
		life.outputs.Add(1)
		go func(name string, isEnabled bool, channel chan FlingEvent) {
			defer life.outputs.Done()
			outputLoggerWorker(name, isEnabled, channel)
		}(output.Name, output.IsEnabled, channels[output.Name].(chan FlingEvent))
	}

	return channels
}

// outputLoggerWorker - runs until its channel is closed on shutdown
func outputLoggerWorker(name string, isEnabled bool, channel chan FlingEvent) {
	for event := range channel {
		if isEnabled {
			log.WithFields(log.Fields{
				"OutputName": name,
				"UniqueID":   event.UniqueID,
			}).Debug(fmt.Sprintf("%s", event.JSON))
		}
	}
}

func handleOutPubSubs(outputs []FlingOutPubSub, life *lifecycle) map[string]interface{} {
	var channels map[string]interface{}
	channels = make(map[string]interface{})

	for _, output := range outputs {
		channels[output.Name] = make(chan FlingEvent, 1000)
		life.outputs.Add(1)
		go func(output FlingOutPubSub, channel chan FlingEvent) {
			defer life.outputs.Done()
			pubSubOutWorker(output.Project, output.Topic, output.AuthFile, channel, &life.publishFailures)
		}(output, channels[output.Name].(chan FlingEvent))
	}

	return channels
}

// pubSubOutWorker - publishes every event from channel until it is closed,
// counting each publish that fails for good in failures.
func pubSubOutWorker(project string, topicName string, authfile string, channel chan FlingEvent, failures *atomic.Int64) {
	ctx := context.Background()

	if project == "" {
		log.Fatal("PubSub output project must be defined")
		panic("Invalid Config")
	}
	if topicName == "" {
		log.Fatal("PubSub output topic must be defined")
		panic("Invalid Config")
	}

	pubSubClient, err := newPubSubClient(ctx, project, authfile)
	if err != nil {
		log.WithFields(log.Fields{
			"project":   project,
			"topic":     topicName,
			"auth_file": authfile,
		}).Fatal(fmt.Sprintf("Could not create pubsub Client: %v", err))
		panic("Couldn't authenticate to pubsub")
	}

	publisher := newPublisher(pubSubClient, topicName)

	results := make(chan publishResult, pubSubMaxOutstandingMessages)
	resultsDone := make(chan struct{})
	go func() {
		defer close(resultsDone)
		logPublishResults(ctx, results, failures)
	}()

	// Runs once the channel is closed on shutdown: Stop sends whatever is
	// still batched and waits for it, then every result is settled and
	// logged, and only then is the client's connection released, before the
	// worker reports itself done.
	defer func() {
		publisher.Stop()
		close(results)
		<-resultsDone

		if closeErr := pubSubClient.Close(); closeErr != nil {
			log.WithFields(log.Fields{
				"topic": topicName,
				"error": closeErr,
			}).Warn("Could not close pubsub client")
		}
	}()

	//send hello message to topic to keep track of what clients, versions etc.. are sending in data.
	// Published directly rather than through the channel, which inputs may
	// already be filling and which is closed on shutdown.
	if initMessage, err := json.Marshal(pubSubInitEntry(topicName)); err == nil {
		results <- publisher.Publish(ctx, &pubsub.Message{Data: initMessage})
		log.WithFields(log.Fields{"topic": topicName}).Info("PubSub Init message queued")
	}

	for event := range channel {
		message, marshalErr := json.Marshal(event.JSON)
		if marshalErr != nil {
			// Skip the event, not the output: returning here used to end
			// publishing for the life of the process.
			log.WithFields(log.Fields{
				"error": marshalErr,
			}).Error("Event Marshalling for pub/sub submission failed")

			continue
		}

		results <- publisher.Publish(ctx, &pubsub.Message{
			Data: message,
		})
	}
}

// newPubSubClient - a client whose Publish RPC retries retryable errors until
// they succeed. The generated client gives every Publish whose context has no
// deadline a 60s gax.WithTimeout covering all of its attempts; appending a zero
// timeout here, after the defaults, removes it. Which codes are retried is left
// at the client's defaults: Unavailable, DeadlineExceeded, ResourceExhausted and
// the like retry with backoff, while PermissionDenied, NotFound and
// InvalidArgument fail at once.
func newPubSubClient(ctx context.Context, project string, authfile string) (*pubsub.Client, error) {
	config := &pubsub.ClientConfig{
		TopicAdminCallOptions: &vkit.TopicAdminCallOptions{
			Publish: []gax.CallOption{gax.WithTimeout(0)},
		},
	}

	var opts []option.ClientOption
	if authfile != "" {
		opts = append(opts, option.WithCredentialsFile(authfile))
	}

	return pubsub.NewClientWithConfig(ctx, project, config, opts...)
}

// newPublisher - batch and publish asynchronously. Waiting on each result capped
// fling at one round trip per message - tens a second - so a busy file backed
// up, blocked the tailer and shipped late.
//
// A slow or unreachable Pub/Sub pushes back on the tail instead of dropping
// events or growing memory without bound. Retryable failures retry until they
// succeed: Timeout 0 leaves each bundle without a deadline, and newPubSubClient
// removes the RPC's own. Until they succeed their messages hold flow control,
// which blocks rather than the library's default of ignoring the limit, so
// Publish blocks, the output channel fills, and the file worker stops reading.
// Only a non-retryable error fails a message, and logPublishResults logs it.
func newPublisher(client *pubsub.Client, topicName string) *pubsub.Publisher {
	publisher := client.Publisher(topicName)
	publisher.PublishSettings.Timeout = 0
	publisher.PublishSettings.FlowControlSettings = pubsub.FlowControlSettings{
		MaxOutstandingMessages: pubSubMaxOutstandingMessages,
		MaxOutstandingBytes:    pubSubMaxOutstandingBytes,
		LimitExceededBehavior:  pubsub.FlowControlBlock,
	}

	return publisher
}

// publishResult - what logPublishResults needs of a *pubsub.PublishResult, so a
// test can hand it settled results without a server.
type publishResult interface {
	Get(ctx context.Context) (serverID string, err error)
}

// logPublishResults - report each publish as it settles. The client retries
// retryable errors until they succeed, so an error here is a non-retryable one
// (PermissionDenied, NotFound, ...) and the event is lost. Each one is counted in
// failures, so shutdown can report whether it lost events.
func logPublishResults(ctx context.Context, results <-chan publishResult, failures *atomic.Int64) {
	for result := range results {
		id, err := result.Get(ctx)
		if err != nil {
			failures.Add(1)
			log.WithFields(log.Fields{
				"error": err,
			}).Error("Failed to publish message")
		} else {
			log.WithFields(log.Fields{
				"id": id,
			}).Debug("Published Message")
		}
	}
}

func handleOutElastics(outputs []FlingOutElastic) map[string]interface{} {
	var channels map[string]interface{}
	channels = make(map[string]interface{})

	for _, output := range outputs {
		channels[output.Name] = make(chan FlingEvent, 1000)
		go elasticOutWorker(output, channels[output.Name].(chan FlingEvent))
	}

	return channels
}

func elasticOutWorker(config FlingOutElastic, channel chan FlingEvent) {
	if config.Template != (FlingElasticTemplate{}) {
		log.WithFields(log.Fields{}).Debug("handling elastic template")
		handleElasticTemplate(config)
	}

	//logstash-%{+YYYY.MM.dd}

}

func handleElasticTemplate(config FlingOutElastic) {
	//FIXME do the thing

}

func pubSubInitEntry(topicName string) map[string]interface{} {
	var logEntry map[string]interface{}
	logEntry = make(map[string]interface{})
	hostname, _ := os.Hostname()

	logEntry["pubsub_topic"] = topicName
	logEntry["fling_version"] = version
	logEntry["hostname"] = hostname
	logEntry["@timestamp"] = get3339Time()
	logEntry["message"] = "Starting up Fling PubSub Output"

	return logEntry
}

func handleInFiles(files []FlingInFile, outputs *router, life *lifecycle) {
	for _, file := range files {
		if file.IsGlob {
			life.inputs.Add(1)
			go func(file FlingInFile) {
				defer life.inputs.Done()
				fileInGlobWatcher(file, outputs, life)
			}(file)
		} else {
			startFileWorker(file, outputs, life, nil)
		}
	}
}

// fileInGlobWatcher - starts a worker for each new match until shutdown. It holds
// its own place in life.inputs while starting them, so a worker's Add always
// lands while the count is above zero.
func fileInGlobWatcher(file FlingInFile, outputs *router, life *lifecycle) {
	if file.GlobInterval == 0 {
		file.GlobInterval = 30
	}
	var globPattern = file.Path
	// The workers of one glob share a registry: a file rotated to a name the
	// pattern also matches is read once, by whichever worker had it first,
	// and not again under its new name - while it drains or after.
	registry := newFileRegistry()
	registry.pattern = globPattern
	watch := newGlobWatch(registry)

	for {
		log.WithFields(log.Fields{
			"path": globPattern,
		}).Debug("Checking for new files in glob")

		paths, _ := filepath.Glob(globPattern)
		for _, path := range watch.newPaths(paths) {
			file.Path = path
			startFileWorker(file, outputs, life, registry)
		}

		select {
		case <-time.After(time.Duration(file.GlobInterval) * time.Second):
		case <-life.ctx.Done():
			return
		}
	}

}

// startFileWorker - registry is shared by the workers of one glob input, and nil
// for a single file.
func startFileWorker(file FlingInFile, outputs *router, life *lifecycle, registry *fileRegistry) {
	log.WithFields(log.Fields{
		"path": file.Path,
	}).Info("Adding tail for file")
	life.inputs.Add(1)
	go func() {
		defer life.inputs.Done()
		fileInWorker(file, outputs, life.finish, registry)
	}()
}

// fileInWorker - tails one path until finish is closed, then delivers what is
// already written, flushes what is still assembling, and returns. If shutdown
// aborts it first, it abandons the rest and returns at once.
func fileInWorker(file FlingInFile, outputs *router, finish <-chan struct{}, registry *fileRegistry) {
	t := newTailer(file.Path, file.ReadFromBeginning, lineCapFor(file), registry)
	shutdown := finish

	log.Info("tailed log")

	aggregators := newSourceAggregators(file)

	// Only armed when aggregating; a nil channel blocks forever in a select, so
	// the non-multiline path never wakes up for this.
	var flushTick <-chan time.Time
	if aggregators != nil {
		flushTicker := time.NewTicker(aggregators.flushInterval)
		defer flushTicker.Stop()
		flushTick = flushTicker.C
	}

	for {
		// Checked on its own first, as router.send does: with a line also
		// ready the select below would pick it half the time, feeding the
		// router lines it only drops, turn after turn, before the abort won.
		if outputs.aborted() {
			abortInput(t, aggregators, file, outputs)

			return
		}

		select {
		case <-shutdown:
			// Finish rather than Stop: deliver everything written so far,
			// then Lines closes and the case below returns.
			t.Finish()
			shutdown = nil
		case <-outputs.abort:
			abortInput(t, aggregators, file, outputs)

			return
		case line, ok := <-t.Lines:
			if !ok {
				// Anything still assembling was cut short by the shutdown, not
				// completed by its own delimiter.
				aggregators.retireAll(file, outputs)
				if !isClosed(finish) {
					log.WithFields(log.Fields{"path": file.Path}).Error("Tailer exited unexpectedly")
				}

				return
			}

			if line.End {
				// A file the tailer will not read again: a rotated file that
				// finished draining, or the content before a copytruncate.
				// Anything still assembling from it was cut short, since no
				// more of it is coming.
				aggregators.retire(line.Source, file, outputs)

				continue
			}

			dispatchLine(line, aggregators.forSource(line.Source), file, outputs)
		case tick := <-flushTick:
			aggregators.idleFlush(tick, file, outputs)
		}
	}
}

// abortInput - shutdown ran out of time for inputs with this one still
// delivering. Stop abandons whatever the tailer has not handed over; anything
// still assembling is dispatched into the abort, which drops and counts it.
func abortInput(t *tailer, aggregators *sourceAggregators, file FlingInFile, outputs *router) {
	t.Stop()
	aggregators.retireAll(file, outputs)
	log.WithFields(log.Fields{"path": file.Path}).Warn("Input aborted by the shutdown deadline; lines not yet read are lost")
}

// isClosed reports whether c has been closed
func isClosed(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}

// sourceAggregators - one multiline aggregator per file a tail is reading. After
// a rotation the tailer reads the old and new files side by side, and their lines
// interleave; a shared aggregator would splice one file's lines into the other's
// records. Nil when the input has no multiline config, and every method is a
// no-op on nil.
type sourceAggregators struct {
	config        FlingMultiline
	path          string
	flushInterval time.Duration
	bySource      map[int]*multilineAggregator
}

func newSourceAggregators(file FlingInFile) *sourceAggregators {
	if file.Multiline == nil {
		return nil
	}

	// Built once up front so a bad config fails here, and to learn the flush
	// interval, which every aggregator from this config shares.
	probe, err := newMultilineAggregator(*file.Multiline)
	if err != nil {
		//Config is validated at startup, so reaching this means a bug
		log.WithFields(log.Fields{
			"path":  file.Path,
			"error": err,
		}).Fatal("Couldn't build multiline aggregator")
	}

	return &sourceAggregators{
		config:        *file.Multiline,
		path:          file.Path,
		flushInterval: probe.flushInterval(),
		bySource:      map[int]*multilineAggregator{},
	}
}

// forSource - the aggregator for one file, created on its first line
func (s *sourceAggregators) forSource(source int) *multilineAggregator {
	if s == nil {
		return nil
	}

	if aggregator, ok := s.bySource[source]; ok {
		return aggregator
	}

	aggregator, err := newMultilineAggregator(s.config)
	if err != nil {
		log.WithFields(log.Fields{
			"path":  s.path,
			"error": err,
		}).Fatal("Couldn't build multiline aggregator")
	}
	s.bySource[source] = aggregator

	return aggregator
}

func (s *sourceAggregators) idleFlush(tick time.Time, file FlingInFile, outputs *router) {
	if s == nil {
		return
	}

	for _, aggregator := range s.bySource {
		if event, ok := aggregator.idleFlush(tick); ok {
			dispatchEvent(event, file, outputs)
		}
	}
}

func (s *sourceAggregators) retire(source int, file FlingInFile, outputs *router) {
	if s == nil {
		return
	}

	if aggregator, ok := s.bySource[source]; ok {
		flushPartialAndDispatch(aggregator, file, outputs)
		delete(s.bySource, source)
	}
}

func (s *sourceAggregators) retireAll(file FlingInFile, outputs *router) {
	if s == nil {
		return
	}

	for source := range s.bySource {
		s.retire(source, file, outputs)
	}
}

// dispatchLine - feed one physical line through the aggregator, if there is one,
// and dispatch whatever records completed
func dispatchLine(line *tailLine, aggregator *multilineAggregator, file FlingInFile, outputs *router) {
	if aggregator == nil {
		// A zero Lines omits the multiline field entirely, so events from
		// non-multiline sources are byte-identical to before.
		dispatchEvent(aggregatedEvent{Text: line.Text, Time: line.Time, LineTruncated: line.Truncated}, file, outputs)

		return
	}

	for _, event := range aggregator.addLine(line.Text, line.Time, line.Truncated) {
		dispatchEvent(event, file, outputs)
	}
}

// flushPartialAndDispatch - emit a record cut short by shutdown or by its file
// finishing a drain, if one was still assembling
func flushPartialAndDispatch(aggregator *multilineAggregator, file FlingInFile, outputs *router) {
	if aggregator == nil {
		return
	}

	if event, ok := aggregator.flushPartial(); ok {
		dispatchEvent(event, file, outputs)
	}
}

// aggregatedEvent - one assembled log record, ready to become a FlingEvent
type aggregatedEvent struct {
	Text      string
	Time      time.Time
	Truncated bool
	// Oversized marks a single physical line that met MaxBytes by itself. Nothing
	// was cut from it, so a limit firing on it does not set Truncated - but a chunk
	// can be both when a lone oversized line is also the tail of a record an
	// earlier limit cut.
	Oversized bool
	// LineTruncated marks an event holding a line the tailer cut at its cap.
	LineTruncated bool
	// Lines is how many physical lines were joined. Emitted as
	// fling.multiline.line_count so a mis-tuned pattern is visible downstream:
	// all-1 means the pattern never matched, values pinned at MaxLines mean it is
	// merging unrelated records.
	Lines int
}

// multilineAggregator - buffers physical lines until a complete record is seen.
// It performs no I/O so it can be exercised directly in tests.
type multilineAggregator struct {
	start    *regexp.Regexp
	cond     *regexp.Regexp
	mode     string
	timeout  time.Duration
	maxLines int
	maxBytes int

	buf             []string
	bytes           int
	firstTime       time.Time
	lastAppend      time.Time
	lastMatchedCond bool
	// truncated is set when a limit cut *this* chunk short, as opposed to draining
	// below, which says the chunk is the tail of one cut earlier. The two are
	// separate because a chunk can be either without being the other.
	truncated bool
	// oversized is set when the limit that fired was MaxBytes against a single
	// line, which cuts nothing. Independent of truncated and draining: a lone
	// oversized line can equally be the tail of a record cut earlier.
	oversized bool
	// lineTruncated is set when the chunk being assembled holds a line the
	// tailer cut at its cap.
	lineTruncated bool
	// draining is set when a limit cut a record short. The lines that follow are
	// the tail of that record rather than records of their own, so they keep being
	// assembled - into further chunks, each still flagged truncated - until a start
	// line opens a genuine new record or the file goes quiet. Without it the
	// remainder of a runaway record shipped as unflagged one-line events, which is
	// the shredding this whole feature exists to prevent.
	draining bool
}

func newMultilineAggregator(config FlingMultiline) (*multilineAggregator, error) {
	switch config.Mode {
	case multilineModeContinueThrough, multilineModeContinuePast,
		multilineModeHaltBefore, multilineModeHaltWith:
	case "":
		return nil, fmt.Errorf("mode is required (one of %s, %s, %s, %s)",
			multilineModeContinueThrough, multilineModeContinuePast,
			multilineModeHaltBefore, multilineModeHaltWith)
	default:
		return nil, fmt.Errorf("unknown mode %q", config.Mode)
	}

	if config.StartPattern == "" {
		return nil, fmt.Errorf("start_pattern is required")
	}

	start, startErr := regexp.Compile(config.StartPattern)
	if startErr != nil {
		return nil, fmt.Errorf("start_pattern %q: %w", config.StartPattern, startErr)
	}

	conditionPattern := config.ConditionPattern
	if conditionPattern == "" {
		// halt_before is the one mode with a sane default: a record runs until the
		// next line that looks like a start line. Everything else would be a silent
		// no-op if defaulted - the continue modes match continuation lines, which
		// never look like a start line, and halt_with would close each record on
		// the very line that opened it, making every record exactly one line.
		if config.Mode != multilineModeHaltBefore {
			return nil, fmt.Errorf("condition_pattern is required for mode %s", config.Mode)
		}
		conditionPattern = config.StartPattern
	}

	cond, condErr := regexp.Compile(conditionPattern)
	if condErr != nil {
		return nil, fmt.Errorf("condition_pattern %q: %w", conditionPattern, condErr)
	}

	if config.TimeoutMS <= 0 {
		return nil, fmt.Errorf("timeout_ms must be greater than 0")
	}

	maxLines := config.MaxLines
	if maxLines <= 0 {
		maxLines = defaultMultilineMaxLines
	}

	maxBytes := config.MaxBytes
	if maxBytes <= 0 {
		maxBytes = defaultMultilineMaxBytes
	}

	return &multilineAggregator{
		start:    start,
		cond:     cond,
		mode:     config.Mode,
		timeout:  time.Duration(config.TimeoutMS) * time.Millisecond,
		maxLines: maxLines,
		maxBytes: maxBytes,
	}, nil
}

// add feeds one whole physical line in; see addLine.
func (a *multilineAggregator) add(text string, lineTime time.Time) []aggregatedEvent {
	return a.addLine(text, lineTime, false)
}

// addLine feeds one physical line in and returns whatever records that
// completed. A single line can close the buffered record and open the next one,
// so more than one event can come back at once.
//
// truncated says the tailer cut the line at its cap. The event that ends up
// holding it is flagged line_truncated. Its discarded end is unknown, so a
// condition_pattern match on its prefix is no evidence either way: a cut line
// makes no condition-based boundary decision - it neither ends the buffered
// record before itself (halt_before, continue_through) nor closes a record
// with itself (halt_with, continue_past). start_pattern, matched on the kept
// prefix, still opens a record when nothing is buffered. Otherwise the line
// joins the current record and always takes the limit path - with the cap
// equal to MaxBytes it is at the record limit by construction - so the usual
// drain carries the rest of the record.
func (a *multilineAggregator) addLine(text string, lineTime time.Time, truncated bool) []aggregatedEvent {
	events := make([]aggregatedEvent, 0, 2)

	// halt_before ends the record *before* the matching line is consumed. That
	// line then opens the next record unconditionally, as it does in Vector -
	// re-checking start_pattern here would orphan it whenever condition_pattern
	// is deliberately broader than start_pattern. It opens one whether or not a
	// record is buffered: with an empty buffer it is still this mode's record
	// boundary, and the buffer is routinely empty here because a limit just cut a
	// record. Requiring one left the drain that limit started running straight
	// across the boundary, flagging the clean record that follows.
	opensNext := false
	if !truncated && a.mode == multilineModeHaltBefore && a.cond.MatchString(text) {
		if len(a.buf) > 0 {
			events = append(events, a.take())
		}

		opensNext = true
	}

	if !truncated && len(a.buf) > 0 && !a.continues(text) {
		events = append(events, a.take())
	}

	startsRecord := a.start.MatchString(text)

	if len(a.buf) == 0 && !opensNext && !startsRecord && !a.draining {
		// Either fling attached part-way through a record, or the pattern does not
		// fit this content. Emit the line on its own - never drop it.
		return append(events, aggregatedEvent{Text: text, Time: lineTime, Lines: 1, LineTruncated: truncated})
	}

	if len(a.buf) == 0 && (startsRecord || opensNext) {
		// A new record opens here, so whatever a limit cut short earlier is over.
		a.draining = false
	}

	a.appendLine(text, lineTime, truncated)

	// Evaluated first and short circuited, so a record closed by its own delimiter
	// never consults the limits and never starts a drain. A cut line closes
	// nothing and always meets the limit.
	closed := !truncated && a.closesRecord(text)
	limitFired := !closed && a.overLimit(truncated)

	if closed || limitFired {
		events = append(events, a.take())

		if limitFired {
			// The rest of this record is still coming; keep assembling it rather than
			// letting it fall out as unflagged single lines. Set after take() so the
			// chunk the limit just cut is flagged by a.truncated alone - an oversized
			// whole line sets neither flag and must not pick one up from here.
			a.draining = true
		}

		// The record's own delimiter arrived, so a record a limit cut short has ended
		// here and the lines that follow are records of their own, not more of its
		// tail. Cleared after take() so this final chunk still carries the flag.
		if closed {
			a.draining = false
		}
	}

	return events
}

// continues reports whether text belongs to the record already buffered.
func (a *multilineAggregator) continues(text string) bool {
	switch a.mode {
	case multilineModeContinueThrough:
		return a.cond.MatchString(text)
	case multilineModeContinuePast:
		// Always true in practice: a continue_past record is closed by
		// closesRecord on the first line lacking the marker, so a buffer only
		// survives to the next call with lastMatchedCond set. Kept explicit rather
		// than folded into the default so the mode's rule stays readable.
		return a.lastMatchedCond
	default:
		// halt_before has already been handled by the caller; halt_with keeps
		// consuming until closesRecord fires.
		return true
	}
}

// closesRecord reports whether text is the final line of the record.
func (a *multilineAggregator) closesRecord(text string) bool {
	switch a.mode {
	case multilineModeHaltWith:
		return a.cond.MatchString(text)
	case multilineModeContinuePast:
		return !a.cond.MatchString(text)
	default:
		// continue_through and halt_before are closed by a later line or by timeout.
		return false
	}
}

func (a *multilineAggregator) appendLine(text string, lineTime time.Time, truncated bool) {
	if truncated {
		a.lineTruncated = true
	}

	if len(a.buf) == 0 {
		a.firstTime = lineTime
	} else {
		a.bytes++ // the newline this line is joined with
	}

	a.buf = append(a.buf, text)
	a.bytes += len(text)
	a.lastAppend = lineTime
	// A cut line's prefix says nothing about its end; its record is cut at the
	// limit anyway, which resets this.
	a.lastMatchedCond = !truncated && a.cond.MatchString(text)
}

// overLimit reports whether the buffered record has hit MaxLines or MaxBytes, and
// records which kind of limit fired. The caller starts the drain; doing it here
// would flag the chunk being taken as the tail of itself.
//
// lineCut says the line just added was cut at the tailer's cap. That cap is
// MaxBytes, so such a line meets the byte limit anyway; it is forced here so the
// rule does not hang on the two numbers agreeing.
func (a *multilineAggregator) overLimit(lineCut bool) bool {
	if !lineCut && len(a.buf) < a.maxLines && a.bytes < a.maxBytes {
		return false
	}

	// A lone line that met MaxBytes by itself was not cut short - it arrived whole
	// and is merely bigger than the ceiling. Calling that truncated is the inverse
	// of the mistake the flag exists to prevent, so it gets its own flag. A
	// MaxLines of 1 genuinely does cut every record, so it stays truncated, and
	// so does a line the tailer cut: its end is gone, so it is never merely
	// oversized.
	if !lineCut && len(a.buf) == 1 && a.bytes >= a.maxBytes && a.maxLines > 1 {
		a.oversized = true
	} else {
		a.truncated = true
	}

	return true
}

// take removes the buffered record and returns it.
func (a *multilineAggregator) take() aggregatedEvent {
	event := aggregatedEvent{
		Text: strings.Join(a.buf, "\n"),
		Time: a.firstTime,
		// A drain chunk is the tail of a record a limit already cut, so it belongs
		// to a truncated record even when nothing cut this chunk itself.
		Truncated:     a.truncated || a.draining,
		Oversized:     a.oversized,
		LineTruncated: a.lineTruncated,
		Lines:         len(a.buf),
	}

	a.buf = nil
	a.lineTruncated = false
	a.bytes = 0
	a.truncated = false
	a.oversized = false
	a.lastMatchedCond = false

	return event
}

// flush emits the buffered record as-is, if there is one.
func (a *multilineAggregator) flush() (aggregatedEvent, bool) {
	if len(a.buf) == 0 {
		return aggregatedEvent{}, false
	}

	return a.take(), true
}

// idleFlush emits the buffered record once the file has been quiet for longer than
// the timeout. Whether going quiet means the record ended legitimately depends on
// the mode: a halt_before or continue_through record is closed by the absence of
// further lines, but a halt_with record never saw its terminator and a
// continue_past record never saw the line its last marker promised, so those two
// were cut short and are flagged.
func (a *multilineAggregator) idleFlush(now time.Time) (aggregatedEvent, bool) {
	if now.Sub(a.lastAppend) < a.timeout {
		return aggregatedEvent{}, false
	}

	incomplete := a.mode == multilineModeHaltWith ||
		(a.mode == multilineModeContinuePast && a.lastMatchedCond)

	event, ok := a.flush()
	if ok && incomplete {
		event.Truncated = true
	}

	// The file has gone quiet, so a record a limit cut short has ended too - the
	// next lines to arrive are new records, not its tail.
	a.draining = false

	return event, ok
}

// flushPartial emits the buffered record because something other than its own
// delimiter cut it short - shutdown, or a rotated file finishing its drain
// mid-record. Marked truncated so a severed record is never mistaken for a
// complete one.
func (a *multilineAggregator) flushPartial() (aggregatedEvent, bool) {
	event, ok := a.flush()
	if ok {
		event.Truncated = true
	}

	return event, ok
}

// flushInterval is how often to check for an idle record. Checking only at the
// timeout itself would let a record wait up to twice the timeout to be emitted.
func (a *multilineAggregator) flushInterval() time.Duration {
	interval := a.timeout / 2

	if interval > maxFlushCheckInterval {
		interval = maxFlushCheckInterval
	}
	if interval < minFlushCheckInterval {
		interval = minFlushCheckInterval
	}

	return interval
}

// setLogFlag - add a flag to ECS log.flags following whichever shape the source
// already uses. An is_json source emitting nested ECS carries a "log" object, and
// writing the flat dotted key alongside it would put the same field in the
// document twice; fling's own plain-text events have no "log" object, so they get
// the dotted key the rest of its fields use.
func setLogFlag(logEntry map[string]interface{}, flag string) {
	if nested, ok := logEntry["log"].(map[string]interface{}); ok {
		nested["flags"] = appendLogFlag(nested["flags"], flag)

		return
	}

	logEntry["log.flags"] = appendLogFlag(logEntry["log.flags"], flag)
}

// appendLogFlag - add a flag to a log.flags value without discarding any the
// application already emitted on an is_json source
func appendLogFlag(existing interface{}, flag string) []string {
	var flags []string

	switch typed := existing.(type) {
	case []string:
		flags = append(flags, typed...)
	case []interface{}:
		for _, value := range typed {
			if text, ok := value.(string); ok {
				flags = append(flags, text)
			}
		}
	case string:
		flags = append(flags, typed)
	}

	return append(flags, flag)
}

// dispatchEvent - turn one assembled record into a FlingEvent and hand it to the
// outputs the input is wired to
func dispatchEvent(event aggregatedEvent, file FlingInFile, outputs *router) {
	var logEntry map[string]interface{}

	log.WithFields(log.Fields{
		"path": file.Path,
		"line": event.Text,
	}).Debug("Processing log line")

	// A line cut at the cap has lost its end, so as JSON it cannot parse. Ship the
	// raw text as a minimal event, flagged, rather than dropping it.
	if file.IsJSON && !event.LineTruncated {
		unmarshalErr := json.Unmarshal([]byte(event.Text), &logEntry)
		if unmarshalErr != nil {
			log.WithFields(log.Fields{
				"message": event.Text,
				"error":   unmarshalErr,
			}).Error("Couldn't parse JSON log line")

			return
		}
	} else {
		logEntry = make(map[string]interface{})
		logEntry["message"] = event.Text
	}

	//FIXME: Inject other pertinent context info
	logEntry["fling.source"] = file.Path

	if _, ok := logEntry["@timestamp"]; !ok {
		logEntry["@timestamp"] = timestampFor(event.Time)
	}

	// Not mutually exclusive: a lone oversized line can also be the tail of a record
	// an earlier limit cut, and then both facts hold of it.
	if event.Truncated {
		setLogFlag(logEntry, multilineTruncatedFlag)
	}
	if event.Oversized {
		setLogFlag(logEntry, multilineOversizedFlag)
	}
	if event.LineTruncated {
		setLogFlag(logEntry, lineTruncatedFlag)
	}

	// Only set when aggregating. Makes a mis-tuned pattern diagnosable from the
	// index itself: every record at 1 means the pattern never matched, records
	// pinned at max_lines mean it is swallowing unrelated lines.
	if event.Lines > 0 {
		logEntry["fling.multiline.line_count"] = event.Lines
	}

	handleInjections(&logEntry, file.Injections)

	dispatchEntry(FlingEvent{UniqueID: "", JSON: logEntry}, file.Outputs, outputs)
}

func handleInjections(logEntry *map[string]interface{}, injections []FlingInjection) {
	for _, injection := range injections {
		if injection.ENVValue != "" {
			(*logEntry)[injection.Field] = os.Getenv(injection.ENVValue)
		} else if injection.Value != "" {
			(*logEntry)[injection.Field] = injection.Value
		} else if injection.Hostname {
			hostname, _ := os.Hostname()
			(*logEntry)[injection.Field] = hostname
		}
	}
}

// dispatchEntry - hand event to each named output, waiting on a full one until
// shutdown aborts the input
func dispatchEntry(event FlingEvent, outputs []string, r *router) {
	for _, output := range outputs {
		ch, ok := r.channels[output].(chan FlingEvent)
		if !ok {
			log.WithFields(log.Fields{
				"output": output,
			}).Error("File references unknown output; dropping event")
			continue
		}
		r.send(ch, event)
	}
}

func handleRotations(rotations []FlingRotation) {
	for _, rotation := range rotations {
		go rotateWorker(rotation)
	}
}

func rotateWorker(rotation FlingRotation) {
	for {
		// add a random offset within a 10 minute window to try and prevent
		//  thundering herd
		window, err := strconv.Atoi(os.Getenv("ROTATE_WINDOW"))

		if err != nil || window < 1 {
			//use a default of 10 minutes
			window = 600
		}

		interval := rotation.RotateInterval + rand.Intn(window)

		log.WithFields(log.Fields{
			"seconds": interval,
		}).Info("Sleeping before rotate")

		time.Sleep(time.Duration(interval) * time.Second)

		rotate(rotation)
	}
}

func rotate(rotation FlingRotation) {
	//Handle the files first
	for _, path := range rotation.Files {
		files, _ := filepath.Glob(path)
		for _, file := range files {

			renameErr := os.Rename(file, file+".old")
			if renameErr != nil {
				log.WithFields(log.Fields{
					"path": file,
				}).Error("Unable to move log file in rotation")

				continue
			} else {
				log.WithFields(log.Fields{
					"path": file,
				}).Info("Moved log file")
			}
		}
	}

	// Perform rotation command
	if rotation.RotateCommand != "" {
		_, cmdError := exec.Command("sh", "-c", rotation.RotateCommand).Output()
		if cmdError != nil {
			log.WithFields(log.Fields{
				"error":   cmdError,
				"command": rotation.RotateCommand,
			}).Error("Rotate command failed")
		} else {
			log.WithFields(log.Fields{
				"command": rotation.RotateCommand,
			}).Info("Rotation command successful")
		}
	}
}

// Get an RFC 3339 Nano Time for use in log timestamps
func get3339Time() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

// timestampFor - stamp an event with when its first line was read rather than when
// it was dispatched; assembling a multi-line record can take until its flush timeout.
func timestampFor(lineTime time.Time) string {
	if lineTime.IsZero() {
		return get3339Time()
	}

	return lineTime.UTC().Format(time.RFC3339Nano)
}

// lineCapFor - the tailer's line cap for an input. A multiline input's cap is its
// record limit, so a line cut at the cap always meets max_bytes and the existing
// drain takes over the rest of that record; there is never a second limit that
// could disagree with the first. Other inputs use max_line_bytes, and zero means
// the tailer's default.
func lineCapFor(file FlingInFile) int {
	if file.Multiline != nil {
		if file.Multiline.MaxBytes > 0 {
			return file.Multiline.MaxBytes
		}
		return defaultMultilineMaxBytes
	}

	return file.MaxLineBytes
}
