# Working in this repo

fling tails log files and ships events to Pub/Sub, BigQuery, Elasticsearch or a
logger. One Go module, one package at the repo root: `main.go`, `tailer.go` (the
file follower, owned in-tree rather than a library) and their tests.

## Formatting

**Run `gofmt -w .` before every commit. `gofmt -l .` must print nothing.**

This is not a style preference — unformatted code produces diff noise that buries
the real change, and it drifts silently because nothing fails the build over it.
If you touch a file, it leaves your hands formatted.

Do not fold a formatting sweep into a behaviour change. If `gofmt -l .` reports
files you did not otherwise modify, format them in their own commit so the
substantive diff stays readable.

`.claude/settings.json` runs `gofmt -w` on any `.go` file after a Write or Edit,
so this is mechanical rather than a matter of remembering. Still check
`gofmt -l .` before committing — the hook only covers files changed through those
tools, not ones written by a script or a `go` command.

## Tests

`go test -race -timeout 20m ./...` is the entire pipeline: unit tests, a
randomized tailer stress test, and end-to-end scenarios that run a compiled fling
against a real Pub/Sub emulator. It takes about seven minutes - two outage tests
each hold Pub/Sub down for over a minute - which is too close to `go test`'s
default 10-minute timeout to leave the flag off. CI runs the same with 50 stress
scenarios (`FLING_STRESS_SCENARIOS=50`) and a 30-minute timeout.

**The emulator tests never skip.** Pub/Sub is the point of this tool, so a green
run that quietly tested nothing is worse than a red one. Missing prerequisites
fail the test naming the command that fixes them. Do not add a build tag, a
`testing.Short()` gate, or a `t.Skip()` to make them optional.

They need a JRE and the gcloud emulator component:

```
brew install openjdk@21
export PATH="/opt/homebrew/opt/openjdk@21/bin:$PATH"
gcloud components install pubsub-emulator
```

`/usr/bin/java` on macOS resolves even with no JDK installed, so check
`java -version` runs, not just that `java` is on PATH.

### Writing tests here

- `main_test.go` — white-box unit tests, `package main`, reaches internals.
- `tailer_test.go` — the file follower in isolation: rotation, truncation,
  partial lines, stop. Fast, no emulator; run with `-race`.
- `tailer_stress_test.go` — randomized scenarios against a real tailer with a
  stalling consumer; every line must arrive exactly once and in order per file.
  6 scenarios by default, 50 in CI. A failure prints its seed: replay it with
  `FLING_STRESS_SEED=<seed> FLING_STRESS_SCENARIOS=1`. Soak locally with
  `FLING_STRESS_SCENARIOS=200`. If it fails, the bug is in the tailer unless the
  scenario breaks one of the limits listed at the top of the file.
- `integration_test.go` — end-to-end, drives the compiled binary and asserts on
  what landed on the subscription.

Two rules the integration suite depends on:

1. **Every wait is bounded, and each bound is an assertion.** No fixed `sleep`
   waiting for the system to catch up. Poll until the condition holds or the
   deadline expires, and on expiry fail with what you wanted versus what you got.
   Prefer signals the process actually emits over elapsed time.

2. **Fixture setup happens before fling starts; appends happen after.** That
   split is what the `read_from_beginning` and tail-mode scenarios exist to test.
   Scenario 1's `ForbiddenLines` is what proves a tail-mode source really skipped
   pre-existing content, and it only means something if the file was populated
   before startup.

## Dependencies

One `go.mod`. A second module for test tooling was removed deliberately: it
duplicated the same transitive tree, so every advisory arrived twice and the test
harness could silently drift to a different Pub/Sub client version than the
binary it was verifying.

Check `govulncheck ./...` after dependency changes.

## Do not commit

The compiled `fling` binary. It is gitignored; build it with `go build .`.
