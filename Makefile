VENV_DIR := .venv
# PYTHON is the interpreter *inside* the virtual environment, which bootstrap creates. It is not a
# way to choose the interpreter that builds it: BOOTSTRAP_PYTHON is (for example
# `make install BOOTSTRAP_PYTHON=python3.11`). Hatch picks the interpreter of its own default
# environment (Python 3.11, see [tool.hatch.envs.default] in pyproject.toml).
BOOTSTRAP_PYTHON ?= python3
PYTHON := $(VENV_DIR)/bin/python
UV ?= uv
HATCH := $(VENV_DIR)/bin/hatch

# uv creates the bootstrap environment and installs Hatch into it. It is required only on the
# branches that create or install something, so a checkout that already has Hatch needs no uv.
REQUIRE_UV = command -v "$(UV)" >/dev/null || { echo "uv is required to run bootstrap; install it from https://docs.astral.sh/uv/getting-started/installation/" >&2; exit 1; }

# Idempotent: the virtual environment is created only while its interpreter is missing and Hatch is
# installed only while it is not an executable regular file. uv does not put pip in the environment,
# does not download an interpreter here, and is never upgraded by a target.
.PHONY: bootstrap
bootstrap:
	@if [ ! -f "$(HATCH)" ] || [ ! -x "$(HATCH)" ]; then \
	$(REQUIRE_UV) || exit $$?; \
	if [ ! -x "$(PYTHON)" ]; then \
		echo "Creating virtual environment..."; \
		"$(UV)" venv --no-python-downloads --allow-existing --python "$(BOOTSTRAP_PYTHON)" "$(VENV_DIR)" || exit $$?; \
	fi; \
	echo "Installing Hatch in virtual environment..."; \
	"$(UV)" pip install --python "$(PYTHON)" hatch || exit $$?; \
	fi

.PHONY: ensure-hatch
ensure-hatch: bootstrap

.PHONY: install
install: ensure-hatch
	@$(HATCH) env create
	@if [ -n "$$CI" ]; then \
		echo "CI detected: skipping pre-commit hook installation"; \
	else \
		$(MAKE) precommit-install; \
	fi

.PHONY: shell
shell: ensure-hatch
	@$(HATCH) shell

.PHONY: reset
reset: clean-all install
	@echo "Project reset complete."

.PHONY: hatch-clean
hatch-clean: ensure-hatch
	@$(HATCH) env remove || echo "No hatch environment to remove"

.PHONY: format
format: ensure-hatch
	@$(HATCH) run format

.PHONY: format-check
format-check: ensure-hatch
	@$(HATCH) run format-check

.PHONY: format-check-changed
format-check-changed: ensure-hatch
	@$(HATCH) run python tools/check_pr_format.py "$(BASE)" "$(HEAD)"

.PHONY: style
style: ensure-hatch
	@$(HATCH) run style

.PHONY: typecheck
typecheck: ensure-hatch
	@$(HATCH) run typecheck

.PHONY: lint
lint: ensure-hatch
	@$(HATCH) run lint

# Bandit exits 0 for an empty, missing or unparsable scope, so tools/check_bandit_report.py also
# checks its JSON report. The guard computes once what is not scanned (virtualenvs, node_modules,
# site-packages) and Bandit's -x and the guard get that same list. There is no skip list: suppress
# a reviewed finding inline, as `# nosec Bxxx # <reason>`. Why each flag: SECURITY.md, "Static
# analysis gate".
BANDIT_REPORT := test-results/bandit.json
BANDIT_INI := test-results/bandit.ini
BANDIT_SCOPE := src examples tools benchmarks
BANDIT := $(HATCH) run python -m bandit -q -f json --ini $(BANDIT_INI)
BANDIT_CHECK := $(HATCH) run python tools/check_bandit_report.py

.PHONY: security
security: ensure-hatch
	@rm -f $(BANDIT_REPORT) && mkdir -p $(dir $(BANDIT_REPORT)) && printf '[bandit]\n' > $(BANDIT_INI)
	@excludes=$$($(BANDIT_CHECK) --print-excludes $(BANDIT_SCOPE)) || exit 1; \
	[ -z "$$excludes" ] || echo "bandit: excluding $$excludes"; \
	status=0; \
	$(BANDIT) -x "$$excludes" -o $(BANDIT_REPORT) -r $(BANDIT_SCOPE) || status=1; \
	$(BANDIT_CHECK) -x "$$excludes" $(BANDIT_REPORT) $(BANDIT_SCOPE) || status=1; \
	exit $$status

.PHONY: check
check: ensure-hatch
	@$(MAKE) lint
	@echo "Lint and type check passed."

.PHONY: lint-workflows
lint-workflows: ensure-hatch
	@$(HATCH) run python tools/lint_release_workflows.py
	@$(HATCH) run python tools/lint_workflow_pins.py
	@$(HATCH) run python tools/lint_hatch_matrix.py

# Read-only: compares Git tags, GitHub Releases, CHANGELOG.md and PyPI. Needs network and a token
# to stay under GitHub's anonymous rate limit: GH_TOKEN=$(gh auth token) make release-audit
.PHONY: release-audit
release-audit: ensure-hatch
	@$(HATCH) run python -m tools.release_audit audit

.PHONY: check-all
check-all: ensure-hatch
	@$(MAKE) lint-workflows
	@$(MAKE) check
	@$(MAKE) test
	@$(MAKE) security
	@echo "All checks passed including tests and security scan."

.PHONY: precommit
precommit: ensure-hatch
	@$(HATCH) run precommit

.PHONY: precommit-install
precommit-install: ensure-hatch
	@$(HATCH) run precommit-install

.PHONY: test
test: ensure-hatch
	@echo "Running tests..."
	@$(HATCH) run test

.PHONY: cov
cov: ensure-hatch
	@$(HATCH) run cov
	@echo "Open htmlcov/index.html in your browser to view the coverage report."
	@echo "coverage.xml generated for Codecov upload."

.PHONY: build
build: ensure-hatch
	@$(HATCH) build

.PHONY: publish-test
publish-test: ensure-hatch
	@$(HATCH) publish --repo test

.PHONY: version
version: ensure-hatch
	@echo "Current version:"
	@$(HATCH) version

.PHONY: docs
docs:
	@if [ -n "$$CI" ]; then \
		echo "CI detected: running MkDocs directly"; \
		python -m pip install --upgrade pip > /dev/null 2>&1 || true; \
		pip install "mkdocs<2.0" "mkdocs-material<10.0" "mkdocstrings[python]<2.0" > /dev/null 2>&1; \
		mkdocs build; \
	else \
		$(MAKE) ensure-hatch > /dev/null; \
		$(HATCH) run mkdocs build; \
	fi

.PHONY: docs-serve
docs-serve: ensure-hatch
	@$(HATCH) run docs

.PHONY: doctor
doctor:
	@echo "Python version:" && $(PYTHON) --version
	@echo "Installed packages:" && $(HATCH) run python -c "import importlib.metadata as m; [print(d.metadata['Name'], d.version) for d in m.distributions()]" || echo "No hatch environment found"
	@echo "Pre-commit hook installed:"
	@if [ -f .git/hooks/pre-commit ]; then echo yes; else echo no; fi

.PHONY: clean
clean:
	@rm -rf *.egg-info dist build __pycache__ .pytest_cache

.PHONY: clean-all
clean-all: clean
	@find . -type d -name "__pycache__" -exec rm -rf {} +
	@find . -type f \( -name "*.pyc" -o -name "*.pyo" \) -delete
	@rm -rf .mypy_cache .ruff_cache .pytest_cache .coverage coverage.xml htmlcov .DS_Store $(VENV_DIR) site

.PHONY: help
help:
	@echo "Available commands:" && \
	grep -E '^\.PHONY: ' Makefile | cut -d ':' -f2 | xargs -n1 echo "  - make"
