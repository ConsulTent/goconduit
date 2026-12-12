# Design: documentation rewrite — reflect the Windows-capable, post-stability API

Date: 2026-12-12 · Status: approved through plan mode; executed through sccgo-lite SDD

## Intent and why

README.md, CONTRIBUTING.md and the issue templates predate both merged branches: the README
carries unsupported claims ("2-3x quicker than TCP/IP", "millions of messages daily"), a dead
godoc.org link and `panic(err)` on `Start`, and no mention of Windows or either sentinel; no
package comment or `ExampleXxx` exists. This rewrite aligns every committed document with the
code on `main` in a professional voice, keeping the fork notice, tagline and both MIT lines.

## Goals, non-goals, anti-goals

- **Goal:** every document states only what the source shows — a README rewritten for the
  current API and platforms; package comments and corrected symbol godoc; five `ExampleXxx`
  functions; CONTRIBUTING/AGENTS/SKILLS on the `mcpcli` model; `llms.txt`; updated templates.
- **Non-goal:** code changes (`examples/` stays POSIX-only), tagging, a CHANGELOG, new API.
- **Anti-goal:** any claim the repo cannot back — "tested in CI", performance numbers,
  enterprise support; a second task ledger (a `WORKING_STATUS.json` mirror).

## Decisions (operator rulings, condensed)

- **Examples:** `ExampleXxx` functions live beside their packages in external `*_test` files
  — godoc does not render out-of-directory examples (correcting CLAUDE.md's "no `_test.go`
  next to source" bullet); each socket example file gets its own `newTempSocket` helper
  (`shortSocketDir` needs `*testing.T`); error branches `panic(err)` (not `log.Fatal`, which
  kills the test binary unnamed); replies use a bare receive, bounded by the `go test`
  timeout; no discard `Logger` — stderr never enters the `// Output:` comparison.
- **Badges and CI wording:** keep the Go Reference badge and the pkg.go.dev link although the
  module 404s (canonical API surface; indexing is an external action left to the operator).
  No CI, coverage or Go Report Card badges, and platform wording describes workflow
  configuration only — the release workflow has no recorded runs, so the Linux proof runs
  locally in a `golang:1.27` container on a `git archive` snapshot.
- **Repo doc set:** no CHANGELOG.md (duplicates the committed spec's breaking-change inventory
  and generated release notes); SKILLS.md added, without a "preferred libraries" section;
  AGENTS.md gains "new third-party dependencies require maintainer approval" (mirrors mcpcli);
  CONTRIBUTING.md points at CLAUDE.md's commands in one line, not a duplicated block.
- **Godoc placement and scope:** already-accurate symbol comments stay untouched (rewrite is
  churn); package comments go on each package's existing primary file, not a per-package
  `doc.go`; this spec is committed so the repo carries the tone/layout rationale.
- **Quick start (README):** the socket path is `filepath.Join(os.TempDir(), "goconduit.sock")`,
  not a fixed `/tmp` literal (cannot bind on Windows); install lines pin `@main` and the README
  states `v0.1.0` predates the documented API (bare `go get` resolves to a tag with neither
  `slog` nor the sentinels); the server ends with `if err := srv.Start(); err != nil {
  log.Fatal(err) }` — the drafted `errors.Is(err, server.ErrSocketInUse)` branch is rejected
  (the sentinel also covers unclassifiable bind failures; `err` is the only true output in
  both; `ExampleServer_Start` and the errors table demonstrate `errors.Is`).
- **Process:** craft lenses (impeccable, hallmark) are not seeded — nothing renders UI. The
  gofmt receipt strips CR before checking (a CRLF worktree would spuriously flag eight files)
  and attributes `gofmt -l` stdin output with `sed "s|<standard input>|$f|"`. No version
  stamp, no STATUS entry: no version constant, no STATUS file, nothing tagged.

## Known residuals (accepted, documented)

- `examples/` is POSIX-only; cross-platform socket paths are a code change outside this plan.
- The module is not indexed on pkg.go.dev; the reference link 404s until indexing is triggered.
- The release workflow has no recorded runs, so no CI claim or badge can be honest.
- `v0.1.0` predates the documented API; install lines pin `@main` until a carrying tag exists.
