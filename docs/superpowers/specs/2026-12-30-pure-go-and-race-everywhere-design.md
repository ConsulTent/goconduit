# Design: a provably pure-Go library and the race detector on every platform

Date: 2026-12-30 · Status: approved in conversation (brainstorming); executed through sccgo-lite SDD

## Intent and why

The operator read the README's "the race detector needs cgo" as a cgo dependency of goconduit
and asked to remove every cgo dependency. First-hand verification found none to remove: no
source file imports C, no file is build-constrained, and with `CGO_ENABLED=0` the library
builds, vets and passes its suite on Windows and Linux. The sentence describes the Go toolchain:
`buildInit` in the `go` command refuses `-race` unless cgo is enabled on every OS except darwin,
and `runtime/race` deliberately imports C so that `runtime/cgo` is linked in. What the documents
get wrong is the reason Windows could not run `-race`: a C compiler exists on the development box,
but Git Bash puts its own `mingw64\bin` ahead of MSYS2's `ucrt64\bin` on `PATH`, so gcc's
`cc1.exe` loads Git's incompatible DLLs and cannot start, and cgo reports only
`exit status 2`. With MSYS2 first, the race lane is green on Windows in both JSON decoder
modes. macOS cross-builds cleanly for arm64 and amd64 with cgo off, and darwin is the one OS
where `-race` passes the cgo gate with cgo disabled.

The operator chose: (1) enforce and document that the library is cgo-free, (2) let the race
detector run on Windows, and (3) test a macOS build where possible.

## Goals, non-goals, anti-goals

- **Goal:** a `CGO_ENABLED=0` build, vet and test step on every CI runner; the race gate on
  every runner; a macOS (Apple Silicon) runner in the matrix; testing separated from releasing
  so CI can run without tagging a version; the six documents state the precise truth.
- **Non-goal:** library code changes, a release, new workflow triggers (still manual-only),
  an Intel macOS runner, Renovate's open dependency branches.
- **Anti-goal:** any claim the repo cannot back — "macOS tested" before the macOS leg is green;
  a bespoke test that inspects the dependency graph for `runtime/cgo` (the cgo-off build
  already fails on any cgo package).

## Decisions (operator rulings, condensed)

- **CI shape:** `.github/workflows/test.yml` runs on `workflow_dispatch` and `workflow_call`, a
  `fail-fast: false` matrix over `ubuntu-latest`, `windows-latest` and `macos-latest` on Go
  1.27.5. Every leg runs `go test -v ./...` (default and `GOEXPERIMENT=nojsonv2`), the
  cgo-disabled lane (`go build ./... && go vet ./... && go test -count=1 ./...`), and the race
  gate `go test -race -count=1 ./test` in both decoder modes. The ubuntu leg also cross-compiles
  for darwin/amd64 with cgo disabled; macOS runs its race gate with `CGO_ENABLED=0`.
  `Manual Release` (`release.yml`) calls `test.yml` and creates the release only when every leg
  is green: Windows and macOS stop being advisory.
- **Why these shapes:** the operator approved them in conversation. A reusable workflow was
  chosen over duplicating the matrix or adding a dry-run switch to the release workflow; every
  leg blocks the release because Windows is supported and its two release runs were green.
- **Documentation:** pure Go, builds and tests with cgo off, and CI runs it that way; `-race` is
  the Go toolchain's one cgo use — a C compiler on Linux and Windows, none on macOS; the Git
  Bash `PATH` rule replaces "never run `-race` on Windows". The macOS row moves from "untested"
  to "tested in CI on Apple Silicon" only once the macOS leg is green. Documents name no runner
  version: the `-latest` labels float, as the existing "Ubuntu and Windows runners" wording
  assumes.
- **Landing order:** `test.yml` reaches the default branch first — GitHub dispatches only a
  workflow whose file is there — and the documents merge only after its first `Test` run is
  green, so no "tested in CI" claim lands before its proof.
- **Process:** craft lenses (impeccable, hallmark) are not seeded — nothing renders UI. The
  repo has no doc-guard script; the guard is a grep for line-number citations in markdown, run
  after every plan and ledger edit. No version stamp: nothing exported changes.

## Known residuals (accepted, documented)

- "Every leg blocks the release" rests on `needs: test` semantics; no deliberately red dispatch
  exercises it.
- `release.yml`'s call into `test.yml` runs for the first time at the next release dispatch;
  nothing short of tagging a release exercises it.
- The Windows and macOS race gates are proven on CI only by dispatching the `Test` workflow. A
  Windows toolchain failure there gets a C-toolchain setup step, never a dropped gate.
- A macOS VM in a container was declined: KVM is exposed to Docker on the development box, but
  it needs a multi-gigabyte image, minutes per boot, and Apple's license permits macOS VMs only
  on Apple hardware. Cross-compilation plus the macOS runner give the same evidence properly.
- `main` moved while this design was reviewed: Renovate's Go 1.27.5 and
  `action-gh-release@v3` bumps merged on 2026-12-14 as two lines of `release.yml`. The plan
  follows both, so the landing reverts nothing.
- The first `Test` dispatch on `main` exposed a test that assumed socket buffers larger than
  macOS's 8 KiB Unix-socket defaults: the oversized send in `TestConnectionLimitsArePerMessage`
  broke with a broken pipe when the server enforced `MaxMessageSize` mid-write. The library
  behaved as its Limits section documents, so only the test changed — it accepts a failed write
  on that send and still requires that no response arrive.
