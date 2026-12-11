# Fling

Fling is a Go log shipper and rotator focused on getting logs into Google Cloud Pub/Sub.

It was built for environments where applications running in containers cannot or prefer not to use stdout logging. Without log rotation, these container-local log files grow until Kubernetes nodes run out of disk — Fling solves both problems by shipping log lines to Pub/Sub and rotating the files on a configurable interval.

## Installation

Download a binary from [GitHub Releases](https://github.com/ptinsley/fling/releases), or install from source:

```bash
go install github.com/ptinsley/fling/v2@latest
```

## Authentication

Fling supports two methods for authenticating to Google Cloud Pub/Sub:

1. **Default credentials** (recommended) — Fling will use [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials) automatically. This includes `GOOGLE_APPLICATION_CREDENTIALS` environment variable, GKE Workload Identity, or credentials configured via `gcloud auth application-default login`. To use default credentials, omit the `auth_file` field from your output configuration.

2. **Explicit service account file** — Set `auth_file` on the Pub/Sub output to the path of a service account JSON key file.

## Usage

```
fling -c <config.json> [-d] [--shutdown-timeout=10s] [--version]
```

| Flag | Description |
|------|-------------|
| `-c`, `--config` | **(required)** Path to JSON configuration file |
| `-d`, `--debug` | Enable debug logging |
| `-i`, `--inotify` | Deprecated and ignored; files are always polled (see [File rotation](#file-rotation)) |
| `--shutdown-timeout` | How long to spend shipping what is already written after SIGTERM or SIGINT (default `10s`); see [Shutdown](#shutdown) |
| `--version` | Print version and exit |

## File rotation

fling polls each tailed file every 250 ms. When the file at the path is renamed or deleted
(size-based rotation such as `app.log` → `app.log.0`, or fling's own
`rotations`), fling follows the new file from its start and keeps reading the old one
alongside it until the old one has been quiet for 5 minutes. Writers that have not reopened
yet keep appending to the old file: forked processes reopen on their own schedule, and after
fling's own rotation an application that only reopens its logs when it restarts writes to
`<file>.old` until then. Lines from the two files can interleave; `multiline` assembles each
file's records separately. A file truncated in place (`copytruncate`) is read again from the start.

A glob such as `app.log*` matches every name a file is rotated through. Each file is read
once, by whichever of the glob's tails opened it first, and once that tail has finished with
it the glob never reads it again under any name. A glob recognises a file it shipped by its
inode plus its first bytes (up to 1 KiB) and its size when it finished: a file with the same
inode but different content at the start, or smaller than the shipped file was, as when the
filesystem reuses a deleted file's inode number, is a new file and is read from the start. A
file deleted before it was finished is not remembered. Each glob
remembers up to 65,536 finished files (about 10 MiB); past that the oldest is forgotten, with
a warning, and replays if it is renamed to another name the glob matches.

Lines can still be lost in these cases:

- **`copytruncate` regrowth.** If the file is truncated and grows back past where fling had
  read within one poll, it looks like an append and the start of the new content is skipped.
  Prefer rename rotation.
- **A rotated file written to after 5 minutes of quiet.** A writer that is silent that long
  after the rotation and then writes to the old file is not seen.
- **Appends to a file a glob has already shipped.** Once a rotated file's drain has ended, lines
  appended to it are not shipped, even if logrotate later moves it to another name the glob
  matches: the glob does not tail a file it has shipped again.
- **A recycled inode that looks like the shipped file.** If the filesystem gives a shipped
  file's inode number to a new file that starts with the same bytes (a fixed header: a
  banner, CSV headers, W3C `#Fields`) and is already at least as large as the shipped file
  when the glob first checks it, it is mistaken for the shipped file and not read. This is
  most likely when the shipped file held little more than its header, for example a rotated
  file from a quiet period.
- **Many rotations during a long output outage.** A rotated file stays open until it has
  been read to the end, and during an outage nothing is read. If enough rotations happen
  before outputs recover to exhaust fling's open-file limit, files rotated in after that
  cannot be opened and are missed.

## Shutdown

On SIGTERM or SIGINT, fling ships what was written before the signal and then exits: every
tailed file, including rotated files still draining, is read up to where it stood when the
signal arrived; records still assembling are flushed, flagged `multiline_truncated`; each
output drains its queue; and the Pub/Sub client sends its last batch. fling then exits 0.

It exits 1 instead, logging what was lost, if:

- **inputs are still reading** when `--shutdown-timeout` minus a short output grace period
  (a quarter of the timeout, at most 2 s) runs out. They are aborted, and the outputs still
  get the grace period to flush what is already queued;
- **outputs have not flushed** by `--shutdown-timeout`. During a Pub/Sub outage publishing
  retries indefinitely, so a shutdown then always runs to the timeout;
- **a publish failed** during the drain, for example because the topic was deleted.

A second signal exits immediately.

Lines written while fling is not running are not shipped: a tail-mode input
(`read_from_beginning: false`) starts at the end of the file.

**Check your supervisor's grace period.** Kubernetes waits `terminationGracePeriodSeconds`
(default 30 s) before SIGKILL. s6-overlay waits `S6_KILL_GRACETIME`, which defaults to only
3000 ms, so under s6 a large backlog can be cut off whatever `--shutdown-timeout` says.

## Configuration Reference

Fling is configured with a JSON file. The top-level structure has three sections: `input`, `rotations`, and `output`.

### input.files[]

| Field | Type | Description |
|-------|------|-------------|
| `path` | string | File path to tail (or glob pattern if `is_glob` is true) |
| `is_json` | bool | Parse each line as JSON instead of wrapping in a `message` field |
| `is_glob` | bool | Treat `path` as a glob pattern and watch for new matching files |
| `glob_interval` | int | Seconds between glob re-evaluation (default: 30) |
| `read_from_beginning` | bool | Start reading from the beginning of the file instead of the end (default: false) |
| `outputs` | []string | List of output names to send lines to |
| `injections` | []object | Fields to inject into every log line (see below) |
| `multiline` | object | Join records that span several lines into one event (see [Multi-line Records](#multi-line-records)). Omit for one-event-per-line. |
| `max_line_bytes` | int | Longest line shipped whole (default and maximum 983040, 960 KiB, sized so an ordinary line fits a default 1 MiB NATS message). Not allowed with `multiline`, whose `max_bytes` is the line limit for that input. See [Long lines](#long-lines). |

### Long lines

A line longer than the input's limit is cut: its first `max_line_bytes` bytes (or `max_bytes`
for a `multiline` input) ship as one event flagged `"log.flags": ["line_truncated"]`, and the
rest of that line, up to its newline, is discarded rather than shipped as further events.
fling never buffers more than the limit for a line, however long it runs.

On an `is_json` input a cut line is not parsed, since its end is missing; it ships as a
minimal event instead: `message` holds the raw cut-off text, alongside the flag, `@timestamp`,
`fling.source` and the input's injections.

The limit defaults to 960 KiB, and that is also the most either setting accepts: a larger value
fails at startup. It bounds the raw line, and is sized so that an ordinary line, wrapped in its
event, fits a default 1 MiB NATS message with 64 KiB to spare (and it is a tenth of Pub/Sub's
10 MB limit). It is not a guarantee on the encoded event: JSON escaping can make the encoded
text larger than the raw line (a `"`, `\` or control character grows), and a multiline record
can exceed `max_bytes` by the line that crossed it. An output with a hard size limit still
checks the encoded event itself.

On a `multiline` input the limit is `max_bytes`, so a cut line always fills its record: the
record carrying it is flagged `line_truncated`, and the continuation lines after it arrive as
`multiline_truncated` chunks, as for any record cut at a limit. Patterns are matched against
the kept prefix of a cut line, the only part fling has. A `start_pattern` match there still
opens a record, but since the line's real end is unknown, `condition_pattern` decides nothing
for it: a cut line never ends the record before it, never closes a record itself, and joins
whatever record is being assembled.

### injections[]

Each injection adds a field to the log entry. Exactly one of `value`, `env_value`, or `hostname` should be set.

| Field | Type | Description |
|-------|------|-------------|
| `field` | string | Key name to inject into the log entry |
| `value` | string | Static string value |
| `env_value` | string | Name of an environment variable whose value will be injected |
| `hostname` | bool | If true, inject the system hostname |

### multiline

By default each physical line becomes one event. That shreds any record spanning
several lines — a MySQL crash backtrace, an InnoDB monitor dump, an nginx `error.log`
entry carrying application stderr — into unrelated documents downstream.

Set `multiline` on an input file to assemble those records before they are published.
Lines are joined with `\n` and the event is timestamped from its **first** line.

| Field | Type | Description |
|-------|------|-------------|
| `start_pattern` | string | **(required)** Regex a line must match to open a new record |
| `condition_pattern` | string | Regex used with `mode` to decide whether the record continues. Defaults to `start_pattern` for `halt_before` only; **required** for every other mode |
| `mode` | string | **(required)** One of the four modes below |
| `timeout_ms` | int | **(required)** Emit a record after this long without a new line. Without it, the last record of an idle file would never ship |
| `max_lines` | int | Force-emit after this many lines (default: 500) |
| `max_bytes` | int | Force-emit at this size, and the line limit for the input (default: 262144; at most 983040, 960 KiB, as for `max_line_bytes`; see [Long lines](#long-lines)) |

Modes match [Vector's file source](https://vector.dev/docs/reference/configuration/sources/file/),
so a pattern can move between the two without reinterpretation:

| Mode | Meaning | Typical use |
|------|---------|-------------|
| `halt_before` | Record ends *before* the next line matching `condition_pattern` | Timestamp-prefixed logs |
| `halt_with` | Record ends *with* the first matching line, inclusive | Explicitly terminated records |
| `continue_through` | Consecutive lines matching `condition_pattern` belong to the record | Indented stack traces |
| `continue_past` | A matching line means the *next* line belongs to the record | Trailing-backslash continuations |

`condition_pattern` is only defaulted for `halt_before`, because that is the one mode where
"a record runs until the next line that looks like a start line" is meaningful. Defaulting it
elsewhere would produce a silent no-op — `halt_with` would close every record on the line
that opened it, and the `continue_*` modes match continuation lines, which never look like a
start line.

Four guarantees worth relying on:

- **No line is ever dropped.** A line arriving with no open record and no `start_pattern`
  match — which happens routinely, since fling seeks to the end of a file and so starts
  mid-record — is emitted on its own. A pattern that matches nothing therefore degrades to
  exactly the old one-event-per-line behaviour rather than losing data.
- **A cut-short record is always marked.** Hitting `max_lines`/`max_bytes`, or shutdown or a
  rotated file finishing its drain mid-record, adds `"log.flags": ["multiline_truncated"]`. Once a limit has
  cut a record, the lines that follow are its tail rather than records of their own, so they
  keep being assembled — into further chunks that stay flagged — until that record ends. It
  ends four ways, and all four end the run of flagged chunks: its own delimiter arrives
  (`halt_with`, `continue_past`), a `start_pattern` line opens a genuine new record, a
  `condition_pattern` boundary line does the same under `halt_before`, or the file goes quiet.
  An idle-timeout flush is *not* marked under `halt_before` or `continue_through`, where
  running out of continuation lines is how a record legitimately ends, but it *is* marked
  under `halt_with` (the terminator never arrived) and `continue_past` (the line the last
  marker promised never arrived).
- **A record that is merely too big is marked differently.** A single whole physical line that
  meets `max_bytes` on its own carries `"log.flags": ["multiline_oversized_line"]` instead of
  `multiline_truncated`. A line that was longer and had to be cut to fit (see
  [Long lines](#long-lines)) lost its end, so it is not merely oversized: it carries
  `multiline_truncated` and `line_truncated`. Anything
  stitched onto it afterwards *was* cut, and is flagged `multiline_truncated` as usual. The two
  are independent rather than exclusive: a lone oversized line that is itself the tail of a
  record an earlier limit cut carries both, because both are true of it. Alert on
  `multiline_truncated` when you care about losing record content, and on
  `multiline_oversized_line` when you care about event size.
- **Every assembled event reports its size.** `fling.multiline.line_count` is the number of
  physical lines joined. This is the field to check when tuning a pattern: every record at
  `1` means the pattern never matched, records pinned at `max_lines` mean it is swallowing
  unrelated lines.

Bad patterns fail at startup, not per line: every regex is compiled when the config loads.

`max_bytes` is advisory — it counts the joined record exactly, but the limit is only checked
after a line is appended, so a record can overshoot by the line that crossed it. A single line
longer than `max_bytes` is cut at `max_bytes` (see [Long lines](#long-lines)), so no event
holds more than `max_bytes` of one line.

**Size it against whatever consumes the topic, not against Pub/Sub.** If your consumer
enforces its own ceiling, `max_bytes` must sit below it with headroom, because that ceiling
almost certainly applies to the whole serialised event rather than to `message` alone:
injected fields cost a few hundred bytes, JSON escaping inflates the message (every joined
newline becomes `\n`, plus quote and backslash escaping), and the overshoot above adds a line.
Truncating here is better than being rejected downstream — a truncated record still arrives
carrying `log.flags`, whereas a rejected one is usually just gone.

#### MySQL error log

> **On MySQL 8, prefer the JSON error log for routed events.** Install
> `component_log_sink_json` and set `log_error_services='log_filter_internal; log_sink_json'`;
> fling can then tail `<log_error>.00.json` with `is_json: true` and no `multiline` at all.
>
> You still want the pattern below on the plain `log_error` file, because the fatal signal
> handler writes crash output (`mysqld got signal`, `Thread pointer:`, `Attempting backtrace`
> and the stack frames) directly to stderr with async-signal-safe calls — it never passes
> through the log sinks, so it is never in the JSON file.

```json
{
    "path": "/var/log/mysql/error.log",
    "outputs": ["elk"],
    "multiline": {
        "start_pattern": "^\\d{4}-\\d{2}-\\d{2}[T ]\\d{2}:\\d{2}:\\d{2}",
        "mode": "halt_before",
        "timeout_ms": 2000
    }
}
```

`[T ]` matches both the MySQL 8.0 form (`2026-07-28T10:23:45.123456Z`) and the older
space-separated form, and tolerates a `log_timestamps=SYSTEM` offset.

Raise `max_lines` / `max_bytes` above the defaults on this source if you care about InnoDB
monitor dumps — they routinely exceed 256 KiB. Nothing is dropped at the cap, but the dump
arrives as several `multiline_truncated` chunks instead of one document, so the transaction
and deadlock detail at the end has to be stitched back together by `@timestamp` and
`fling.source`.

#### MySQL slow query log

Every record here spans several lines, so without assembly the log is unusable.

```json
{
    "path": "/var/log/mysql/slow.log",
    "outputs": ["elk"],
    "multiline": {
        "start_pattern": "^# User@Host:",
        "mode": "halt_before",
        "timeout_ms": 2000
    }
}
```

**Anchor on `# User@Host:`, not `# Time:`.** MySQL writes `# Time:` only when the timestamp
changed since the previous entry, so queries landing in the same second omit it — a
`^# Time:` anchor silently merges those queries into the record above. Anchoring on
`# User@Host:`, which every entry has, is what Filebeat's mysql module does too.

The trade-off is that the `# Time:` belonging to the *next* entry attaches to the end of the
current record. Each query still keeps its own `# User@Host`, `# Query_time` and SQL together,
which is what matters for parsing. The header lines MySQL writes at startup (`Tcp port:`,
`Time Id Command Argument`) precede any `# User@Host:` and so ship as individual lines.

#### nginx error log

```json
{
    "path": "/app/log/nginx/error.log",
    "outputs": ["elk"],
    "multiline": {
        "start_pattern": "^(\\d{4}/\\d{2}/\\d{2} \\d{2}:\\d{2}:\\d{2} |\\[ [EWIDC] \\d{4}-\\d{2}-\\d{2} )",
        "mode": "halt_before",
        "timeout_ms": 1000
    }
}
```

Matches nginx's own `2026/07/28 10:23:45 [error] …` prefix and Passenger's
`[ E 2026-07-28 … ]` prefix; untimestamped stderr and backtrace lines attach to the
entry above them. Sample real `error.log` content before rolling a pattern out widely —
what lands in that file varies by application.

#### Known limitations

- **`is_json` with `multiline`** is allowed — the record is assembled first, then parsed as
  JSON, which covers pretty-printed JSON. But an unparseable result is dropped rather than
  degraded, so a mismatched pattern on a JSON source loses the whole record instead of one
  line. Prefer `is_json` alone for newline-delimited JSON. When the parsed record already
  carries a nested `log` object, the truncation flag is added inside it rather than as a flat
  `log.flags` key, so the document never carries the same field twice.
- **Wide globs are unbounded.** Memory is roughly `max_bytes` × number of tailed files. That
  is fine for a specific file, but putting `multiline` on an open-ended glob has no ceiling.
- **Keep `timeout_ms` above the 250 ms poll interval.** fling reads each file every 250 ms
  when it is idle, so a continuation line written just after a record's first line can arrive
  up to 250 ms later. A `timeout_ms` below that can flush the record before its continuation
  is read, splitting it in two. 500 ms or more is safe.

#### Ruby / Java stack traces on a plain-text app log

```json
{
    "multiline": {
        "start_pattern": "^\\d{4}-\\d{2}-\\d{2}",
        "condition_pattern": "^(\\s|from\\s)",
        "mode": "continue_through",
        "timeout_ms": 1000
    }
}
```

### rotations[]

| Field | Type | Description |
|-------|------|-------------|
| `files` | []string | Glob patterns of files to rotate |
| `rotate_command` | string | Shell command to run after files are renamed (see [Log Rotation](#log-rotation)) |
| `rotate_interval` | int | Base interval in seconds between rotations |

### output.pubsub[]

| Field | Type | Description |
|-------|------|-------------|
| `name` | string | Identifier referenced by `outputs` in input files |
| `project` | string | Google Cloud project ID |
| `topic` | string | Pub/Sub topic name |
| `auth_file` | string | Path to service account JSON key (omit for default credentials) |

Events are published in batches, several in flight at once, so they can reach the topic out
of file order. Subscribers without message ordering never had an order guarantee anyway; order
by `@timestamp` downstream. A multi-line record always travels as one message, so its lines
stay together and in order.

If Pub/Sub is slow or unreachable, publishing retries until it succeeds. Once 1000 messages
or 64 MB are waiting, fling stops reading new lines until they drain, so a backlog waits in
the log file instead of in memory. Events Pub/Sub rejects outright (for example, a missing
topic or a permission error) are logged and dropped.

### Environment Variables

| Variable | Description |
|----------|-------------|
| `ROTATE_WINDOW` | Maximum random offset in seconds added to `rotate_interval` (default: 600). See [Log Rotation](#log-rotation). |

## Log Rotation

Fling can rotate log files on a schedule. Each rotation cycle:

1. Renames matching files to `<filename>.old`.
2. Executes `rotate_command` via a shell (`sh -c`).

**Why `rotate_command` exists:** After Fling renames a log file, the application that writes to that file still has the old file descriptor open and will continue writing to the renamed `.old` file. The `rotate_command` is used to signal the application to reopen its log files — typically by sending it a signal or using its own reopen command (e.g., `nginx -s reopen`).

**Thundering herd prevention:** When many Fling instances rotate simultaneously, the downstream applications may all restart at once. To avoid this, Fling adds a random offset (0 to `ROTATE_WINDOW` seconds, default 600) to each `rotate_interval`. Set `ROTATE_WINDOW` to tune the spread, or set it to a small value (e.g., `1`) to effectively disable randomization.

## Configuration Example

```json
{
    "input": {
        "files": [
            {
                "path": "/app/log/production.log",
                "outputs": [
                    "elk"
                ],
                "injections": [
                    {
                        "field": "hostname",
                        "hostname": true
                    },
                    {
                        "field": "appname",
                        "env_value": "APPNAME"
                    },
                    {
                        "field": "generator",
                        "value": "rails"
                    }
                ]
            },
            {
                "path": "/app/log/nginx/access.json.log",
                "is_json": true,
                "outputs": [
                    "bigquery",
                    "elk"
                ],
                "injections": [
                    {
                        "field": "srchost",
                        "env_value": "HOSTNAME"
                    },
                    {
                        "field": "appname",
                        "env_value": "APPNAME"
                    },
                    {
                        "field": "generator",
                        "value": "nginx_access"
                    }
                ]
            }
        ]
    },
    "rotations": [
        {
            "files": [
                "/app/log/nginx/access.json.log",
                "/app/log/nginx/error.log"
            ],
            "rotate_command": "nginx -s reopen",
            "rotate_interval": 300
        }
    ],
    "output": {
        "pubsub": [
            {
                "name": "elk",
                "project": "project",
                "topic": "fling-logs"
            },
            {
                "name": "bigquery",
                "project": "project",
                "topic": "fling-logs-bigquery"
            }
        ]
    }
}
```

## Releasing

```bash
git tag -a vX.X.X -m 'about this version'
git push origin vX.X.X
goreleaser --rm-dist
```
