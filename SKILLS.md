# Skills used in this repository

Upstream sources of the skills [CONTRIBUTING.md](CONTRIBUTING.md) tells AI
agents to load. Repo-wide agent instructions: [AGENTS.md](AGENTS.md).

## Process — [obra/superpowers](https://github.com/obra/superpowers)

Loaded as the `superpowers:` plugin; each skill lives under `skills/<name>/`:
`brainstorming`, `writing-plans`, `subagent-driven-development`,
`executing-plans`, `verification-before-completion`,
`requesting-code-review`, `finishing-a-development-branch`.

## Review — [DietrichGebert/ponytail](https://github.com/DietrichGebert)

Loaded as the `ponytail:` plugin ($ponytail): runs on the plan before
executing and on the diff before finishing; the diff's best outcome is
getting shorter.

## Convergence — [ConsulTent/ai-skills](https://github.com/ConsulTent/ai-skills)

Loaded as the `sccgo:` plugin; `$sccgo-lite` runs the maintained workflow of
design, plan, task-by-task execution and convergence reviews.

## Go conventions — [samber/cc-skills-golang](https://github.com/samber/cc-skills-golang)

Installed as user-level skills: `golang-code-style`, `golang-naming`,
`golang-error-handling`, `golang-testing`, `golang-project-layout`,
`golang-documentation`; `golang-concurrency`, `golang-context` and
`golang-security` when a change touches them.

## Dependencies

The module has no third-party dependencies and uses the Go standard library
only. Adding one requires maintainer approval.
