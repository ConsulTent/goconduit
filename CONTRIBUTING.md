# Contributing to GoConduit

goconduit is maintained with AI agents, and contributions are expected to be
produced by an agent following the workflow below. Humans review diffs;
agents do the typing. The binding rules live in [README.md](README.md)
(user-facing contract) and [CLAUDE.md](CLAUDE.md) (architecture, commands,
testing) — this file adds only the workflow and the skills to load.
Repo-wide agent instructions: [AGENTS.md](AGENTS.md). Upstream sources of
the skills: [SKILLS.md](SKILLS.md).

## Prerequisites

Go 1.27 or later. Nothing else to install for the library, which is pure Go.
A C compiler is needed only for `go test -race` on Linux and Windows.

## Commands

The commands are in the Commands section of [CLAUDE.md](CLAUDE.md).

## Platform notes

- The test suite runs on Linux, Windows and macOS.
- Windows limits a Unix socket path to 107 bytes. That is why socket tests in
  `test/` take their path from the `shortSocketDir` helper and the socket
  examples beside the packages take theirs from `newTempSocket`.
- `go test -race` needs a C compiler on Linux and Windows, and none on macOS.
  On Windows, MSYS2's `ucrt64/bin` must come before Git for Windows'
  `mingw64/bin` on `PATH`; otherwise the build fails with
  `cgo.exe: exit status 2` and no compiler output.
- CI is manual and nothing runs on pull requests: `Test` can be dispatched
  on its own, and `Manual Release` runs it before tagging. Run the commands
  yourself and say which OS you ran them on.
- The programs under `examples/` run only on POSIX systems.

## Workflow

1. **Design first**: record the outcome as a dated design doc under
   `docs/superpowers/specs/`, named `YYYY-MM-DD-<topic>-design.md`.
2. **Plan**.
3. **Execute task by task**, with an implementer and a reviewer per task.
4. **Review with `$ponytail`** on the plan and on the diff.
5. **Version**.
6. **Verify before done**: `go vet ./...`, `go test ./... -count=1`, both
   again with `CGO_ENABLED=0`, gofmt clean, documentation in step with the
   code.

The maintainer runs this workflow through `$sccgo-lite`.

## Versioning and releases

Releases are Git tags created by dispatching `.github/workflows/release.yml`
with a `version` input. Versions follow semver. The project is pre-1.0, so a
breaking change rides a minor release. The `v0.1.0` tag predates the current
API; a release that carries the documented API also replaces `@main` in the
README.md and `llms.txt` install lines with that tag.

## Skills to load

- Process: the `superpowers:` plugin.
- Review: `$ponytail`.
- Go conventions: `golang-code-style`, `golang-naming`,
  `golang-error-handling`, `golang-testing`, `golang-project-layout`,
  `golang-documentation`; `golang-concurrency`, `golang-context` and
  `golang-security` when a change touches them.
- Convergence: `$sccgo-lite`.

## Pull requests

- One subject per pull request.
- A behavior change to an exported symbol comes with a test and updates
  README.md, `llms.txt`, the package godoc, any affected example and the
  CLAUDE.md and AGENTS.md sections that describe or state it.
- Say which commands ran on which OS.

## Reporting issues

Bug reports use the issue template.
