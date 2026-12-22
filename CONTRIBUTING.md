# Contributing Guide

We welcome contributions to the `azure-functions-db-python` project.


## Contributor-reserved issues

Issues labeled `good first issue` or `help wanted`, and issues assigned to or actively claimed by an external contributor, are **reserved for outside human-led contributors** (including code prepared with AI tools under a contributor's direction and review).

- You may start an **unclaimed** issue and submit a PR without advance maintainer approval or GitHub Assignee permission. First check the issue, Assignees, discussion and open PRs. A comment expressing interest is encouraged but optional; coordinate rather than duplicate someone else's work.
- The owner, maintainer-operated coding agents, and automated backlog-clearing jobs must not take these issues away, implement competing solutions, silently change their labels/scope or close them. A generic instruction to clear the backlog is **not** an exception.
- Maintainers are available to answer questions, confirm assignments, run protected verification, review and merge contributor PRs. They may change a reservation only through a **documented, issue-specific decision**, after coordinating any active contributor handoff; claims are not automatically expired.
- See [AGENTS.md — Contributor-reserved issues](AGENTS.md#contributor-reserved-issues) for the full owner/agent workflow. Required CI, review and release rules remain unchanged.

## Branch Strategy

Use GitHub Flow and branch from `main`.

Recommended branch prefixes:

- `feat/` for new features
- `fix/` for bug fixes
- `docs/` for documentation-only changes
- `chore/` for tooling and maintenance
- `ci/` for workflow updates

## PR review outcomes

Use the same decision labels for every PR, whether human-authored or AI-assisted:

- **`APPROVE`** a reviewed, non-blocking change; optional suggestions can accompany approval instead of delaying it.
- **`REQUEST_CHANGES`** for an actionable must-fix defect, with the affected code and required correction clearly identified.
- **`COMMENT`** when asking a question or when a review is not yet decisive. The author cannot approve their own PR; never imply an AI review is an independent human approval.
- Code approval and GitHub Actions **run approval** are separate. `action_required`, pending, failed or stale required CI checks do not permit merge, even if a code review is approved. Confirm final-head CI, resolved blocking findings, applicable independent/security/integration requirements and the maintainer's merge decision before merging.

See [AGENTS.md — PR review outcomes](AGENTS.md#pr-review-outcomes-common-decision-rules). Existing repository-specific branch, release, security and required-review safeguards continue to apply.

## Pull Request Review and Merge Policy

Apply identical PR review criteria to human-only and AI-assisted work
(OpenCode, Codex, Claude Code, ChatGPT, Copilot, and others).
Implementation tool choice never adds a mandatory AI review route.

- Open an issue-linked, focused PR with relevant tests, docs and a
  truthful account of checks performed or omitted.
- Trust required **GitHub CI** checks at the final head for official
  automated validation. Running `make check-all` locally is recommended,
  not a separate merge condition; do not assume a specific runner model.
- Review correctness, tests, security, maintainability and compatibility.
  AI review outputs are advisory inputs, not approvals or CI substitutes.
- Resolve actionable findings; the responsible maintainer decides on
  merge after checking required CI and existing runtime, security,
  release and integration safeguards. Permission/publishing changes
  receive explicit independent scrutiny.

## Development Workflow

1. Create a branch from `main`.
   ```bash
   git checkout main
   git pull origin main
   git checkout -b feat/your-feature-name
   ```
2. Write code and tests.
3. Run the local quality gate when practical; required GitHub CI is authoritative.
   ```bash
   make check-all
   ```
4. Push and create a pull request.
   ```bash
   git push origin feat/your-feature-name
   ```

## Local development quickstart

The package supports Python 3.11 through 3.14. Install Python 3.11 for the
Makefile workflow because the default Hatch environment runs on Python 3.11.
The standard checks do not require a running database, Docker, Azurite, or Azure
Functions Core Tools; tests that need those services skip when their connection
settings are absent.

From a fresh clone, bootstrap the project-managed virtual environment and Hatch
environment with [uv](https://docs.astral.sh/uv/getting-started/installation/)
on your `PATH`:

```bash
make install
```

`make install` uses uv to create `.venv` and install Hatch into it, then Hatch
creates its Python 3.11 development environment with its uv installer. Hatch,
Hatchling and the Make commands are unchanged. The target needs uv only while
`.venv/bin/hatch` is missing, and it fails with a clear message when uv is
absent. uv does not download an interpreter here, and it does not put pip in
`.venv` or in the Hatch environment: install packages with `uv pip install
--python ...` instead of `pip`.

`PYTHON` in the Makefile is the interpreter inside `.venv`, created by the
bootstrap. To choose the interpreter that creates `.venv`, set
`BOOTSTRAP_PYTHON` (default `python3`), for example
`make install BOOTSTRAP_PYTHON=python3.11`.

The Makefile needs a POSIX `make` and shell, so these commands work on Linux,
macOS and WSL 2 (recommended on Windows; clone inside the Linux filesystem). In
native PowerShell, `make` is not available. Install uv, then create the
environment and run the Hatch scripts the `make` targets wrap (defined in
`pyproject.toml`) yourself:

```powershell
uv venv --no-python-downloads --python 3.11 .venv
uv pip install --python .venv\Scripts\python.exe hatch
.venv\Scripts\hatch.exe env create
.venv\Scripts\hatch.exe run lint
```

The native PowerShell sequence has not been run end to end; WSL 2 is the
supported route on Windows.

CI installs the `quality` and `test` jobs of `ci-test.yml` with uv 0.13.9
(`astral-sh/setup-uv`, checksum-verified). The `dev` extra contains no database
driver; the `postgres`, `mysql`, `mssql` and `all` extras do, and `pyodbc` needs
the unixODBC headers to build when no wheel exists for your platform. CI
supplies the database-backed coverage.

Then run the standard verification commands:

```bash
make test
make lint
make typecheck
make build
```

Database integration tests require the corresponding `TEST_POSTGRES_URL`,
`TEST_MYSQL_URL`, or `TEST_MSSQL_URL`. Live checkpoint-store tests require
`TEST_AZURITE_CONN_STR`. CI supplies service-backed coverage for these paths;
they are not required for the standard local workflow above.

## Project Commands

```bash
make format      # Format code with ruff
make lint        # Lint with ruff
make typecheck   # Type check with mypy
make test        # Run tests
make cov         # Run tests with coverage
make check-all   # Run the full local gate
```

Before opening a PR, run `ruff format --check <changed-python-files>` (or
`ruff format <changed-python-files>` to fix them). `make format-check` checks
`src` and `tests` without changing files. CI checks those same trees and also
reports formatting failures on changed Python files in a dedicated step.

## GitHub Actions Pinning

All external `uses:` references in `.github/workflows/` MUST pin to a
full 40-character commit SHA with a trailing comment documenting the
released version or channel. Example:

```yaml
- uses: actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd # v6
```

This applies to first-party (`actions/*`, `github/*`, `azure/*`) and
third-party Actions alike.

**Rationale.** Mutable tags (including immutable-looking version tags
like `@v6.0.1`) can be retroactively moved by an attacker who gains
write access to the upstream repository. The
[`tj-actions/changed-files` compromise (CVE-2025-30066, March 2025)](https://www.cve.org/CVERecord?id=CVE-2025-30066)
demonstrated this exact failure mode: ~23,000 repositories had their CI
secrets exfiltrated, and only workflows that pinned to a commit SHA were
safe. GitHub's own guidance now identifies SHA pinning as
[the only way to use an Action as an immutable release](https://docs.github.com/en/actions/security-for-github-actions/security-guides/security-hardening-for-github-actions#using-third-party-actions),
and OpenSSF Scorecard's
[`Pinned-Dependencies` check](https://github.com/ossf/scorecard/blob/main/docs/checks.md#pinned-dependencies)
flags anything weaker as Medium-risk.

Dependabot updates SHA-pinned references on the configured schedule and
keeps the trailing version comment in sync, so the human-readable
context never drifts from the pinned commit.

**Approved exceptions.** The following mutable refs are the only ones
permitted in this repository and are flagged with an inline comment at
the call site:

- `pypa/gh-action-pypi-publish@release/v1` — PyPA-maintained stable
  release channel; this pinning style is explicitly recommended upstream.
- Local composite actions (`uses: ./...`) — versioned with the repo.

When adding a new external Action, resolve the SHA with
`git ls-remote <repo-url> 'refs/tags/<tag>^{}'`. The trailing `^{}`
**dereferences** the ref to its target commit; without it, an
*annotated* tag returns the tag-object SHA instead of the commit SHA,
and the tag-object SHA is **not** a valid `uses:` target.

```bash
# Annotated tag — the two forms return *different* SHAs:
git ls-remote https://github.com/Azure/login 'refs/tags/v3.0.0' 'refs/tags/v3.0.0^{}'
# 93381592...   refs/tags/v3.0.0       <- tag object, do NOT pin to this
# 532459ea...   refs/tags/v3.0.0^{}    <- commit, pin to this one

# Lightweight tag — only the non-deref form returns a row, and it is
# already the commit SHA. Always include the `^{}` form anyway so the
# same command works for both tag types:
git ls-remote https://github.com/actions/setup-python 'refs/tags/v6' 'refs/tags/v6^{}'
```

Single-quote the `refs/...^{}` argument so the `{}` and `^` are not
interpreted by your shell (notably zsh with `EXTENDED_GLOB`).

## Example Coverage Policy

For regression tests with non-obvious lease, checkpoint, transaction or async
cleanup setup, use a single-line English docstring explaining the failure being
prevented. Add a brief inline comment only for a surprising fake or deliberate
concurrency order. Prefer expressive names and leave straightforward tests
uncommented; do not add a comment quota or Given/When/Then boilerplate.

Examples are part of the supported API experience and should stay verified.

- Keep one representative example for the minimal DB trigger polling workflow.
- Keep one complex example for multi-table and SQLAlchemy-heavy behavior.
- Add or update smoke tests whenever an example changes.
- Prefer lightweight smoke coverage over infrastructure-heavy end-to-end tests.

## Issue Scope

Follow the [repository-scope rules in AGENTS.md](AGENTS.md#repository-scope)
when opening or editing an issue, including the checks before and after saving.
Explain this repository's problem, evidence, user impact, and completion criteria,
and state why any external project or source is relevant.

## Title Convention

This section is the single source of truth for issue, pull request, and commit titles in this repository. `AGENTS.md`, the pull request template, the issue forms, and the documentation site point here instead of restating the rules.

Issues, pull requests, and the final squash commit on the default branch all use:

```text
type: description
type(scope): description
```

- Write titles in English.
- `type` and `scope` are lowercase. Put exactly one space after the colon.
- `scope` is optional. Add it only when it narrows the area; do not add one just for uniformity.
- `description` states what changes and why, concisely. Start with a lowercase word, but keep the spelling of API names, acronyms, error codes, and proper nouns.
- No trailing period.
- No priority, size, status, or owner markers, and no bracket prefixes such as `[Bug]`, `[Feature]`, or `[WIP]`. Use labels and Draft pull requests instead.
- An issue title may describe the problem; the pull request title describes the change that resolves it. Keep them aligned when they cover the same work, without forcing identical wording when the scope differs.
- Do not put issue numbers in pull request titles. Link issues in the pull request body with `Closes #123` or `Refs #123`.

| type | use for |
|---|---|
| `feat` | a user-facing feature or capability |
| `fix` | a bug fix in product behavior |
| `docs` | documentation only |
| `test` | adding or changing tests |
| `perf` | a performance improvement |
| `refactor` | internal restructuring that keeps external behavior |
| `ci` | CI and automation workflows |
| `build` | build, packaging, and dependency changes |
| `chore` | maintenance that fits none of the above |
| `style` | formatting only, no behavior change |
| `revert` | reverting an earlier change |

A breaking change adds `!` before the colon: `type!: description` or `type(scope)!: description`. Whether a change is breaking, and how it is released, is decided by the Release Process in [AGENTS.md](AGENTS.md), not by the title alone. Release Please reads these titles from the squash commits on `main`: `fix` and `feat` drive the version bump, and the other types only shape the changelog.

Examples:

```text
fix: preserve the first scalar column
feat(reader): add an optional row limit
docs(readme): clarify the local setup steps
refactor!: rename the public configuration keys
```

Not accepted: `[Bug] crash on save` (bracket prefix, no type), `Fix: crash on save` (uppercase type), `feature: add export` (type not in the table), `fix: crash on save.` (trailing period), `fix: preserve the first scalar column (#503)` (the pull request number belongs in the body).

Pull requests are squash-merged and the pull request title becomes the final commit title. GitHub appends the pull request number by itself, so `fix: preserve the first scalar column` lands on `main` as `fix: preserve the first scalar column (#503)`. Do not write that number into the title yourself — the check rejects a title ending in `(#123)`, because it would be doubled. Link the issue from the pull request body instead, for example `Closes #503`. The **PR title** check validates the format whenever a pull request is opened, edited, reopened, or updated. Individual commits on a branch are not checked.

Issue titles are not enforced. Anyone can open an issue without knowing this convention; maintainers adjust the title during triage.

### Breaking-change classification

Use `!` in a Conventional Commit/PR title, or a `BREAKING CHANGE:` footer in the **final squash commit**, only when a change makes an existing supported consumer usage incompatible or changes a supported observable contract incompatibly. Base the decision on verified behavior before and after the change, not on size, risk, security motivation, or which tool authored it. Public APIs, required configuration, authentication defaults, supported runtimes, published output formats, and generated application behavior may all be contracts. A security fix can be breaking if it changes a supported calling pattern; a refactor, dependency bump, CI scan, test change, or performance fix is not automatically breaking. When unsure, verify the affected contract before applying the marker. The existing PR-title check validates **syntax**, not compatibility. A squash commit marker influences Release Please; a Markdown `## BREAKING CHANGE` heading in a PR body alone does **not** guarantee that the final commit is marked breaking.

#### Local examples

- **Breaking (hypothetical):** Removing the documented `DbBindings.output`
  decorator or its supported `arg_name` option would break existing handler
  declarations. A supported output-signature change would likewise need a
  migration path; verify the affected calling pattern before classifying it.
- **Non-breaking:** An internal retry or cleanup refactor that preserves the
  documented inputs, outputs, delivery guarantees and error contracts.
- **Compatible security hardening:** Adding a CI scan does not itself change a
  supported consumer contract and is not automatically breaking.
- **Generated outputs:** If an example or generated Function App changes,
  assess whether existing deployments or consumers regenerating their app
  become incompatible; a changed file alone is not enough.
- **Uncertain contract:** Verify the shipped signature and documented usage
  before deciding whether a connection-option change needs a breaking marker.

## Releases

Merging to `main` does not publish a release.

Release Please keeps an open **Release PR** showing what the next version would
be; merging that PR is what cuts the release, and it is what creates the `v*`
tag that starts the publish workflow. Publishing happens only after the release
verification requirements have been satisfied. Contributors never need to bump a
version or tag anything in an ordinary pull request.


For this primarily solo-maintained package, routine user-facing changes
are normally bundled into **at most one planned release per week**, with
no obligation to release during a quiet week. Urgent security, production
regression and failed-candidate corrections can be shipped sooner after
the maintainer records the reason in the Release PR.

See [release cadence and emergency exceptions](docs/release_process.md#release-cadence)
and `AGENTS.md` for the maintainer-only procedure.

## Code of Conduct

Be respectful and inclusive. See our [Code of Conduct](CODE_OF_CONDUCT.md) for details.
