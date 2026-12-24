# Repository Guidelines

## Project Structure & Module Organization

Data Collector is one program with two live paths: the minute grid (`minute-capture`) and the Binance and Bybit event streams (`capture`).

- `data_collector/`: the minute grid in `minute*.py`; the event streams in `app.py`, `binance_capture.py`, `rawrun.py`, `runreader.py` (reads a run, however it ended), `lane.py`, `writer.py`, `journal.py`, `segments.py`, `queues.py` and `clock*.py`. Keep the package flat, because each event run stores a copy of `data_collector/*.py`.
- `tests/`: `unittest` suites with synthetic and recorded fixtures. `test_golden.py` proves the on-disk formats stay the same. Leave `tests/fixtures/golden` out of code searches (`git grep PATTERN -- ':!tests/fixtures/golden'`): it holds copies of the removed code.
- `config/`: the two event-stream configs.
- `experiments/`: research notebooks and bounded probes. The notebooks are the owner's research. Generated captures belong in ignored `data/` or `experiments/results/`.
- `SPEC.md` is the contract of both paths. `docs/` holds the collection scope, feeds, run instructions, acceptance gates and research. `docs/agents/` configures the engineering skills.
- `PLANS.md` records what has been observed and what comes next.

## Build, Test, and Development Commands

Use Python 3.12 from the repository root. Create the environment and install pinned dependencies:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock
```

Run these with `.venv/bin/python`:

- `-m pip wheel --no-deps . -w dist`: build a distributable wheel.
- `-m unittest discover -s tests -v`: run all repository tests.
- `-m unittest tests.test_dc_writer -v`: run a focused suite.
- `-m unittest tests.test_golden`: check the on-disk formats after each change.

`python -m data_collector` exposes the minute commands (`minute-capture`, `minute-read`, `minute-seal` and others) and the event-stream commands `config-check`, `capture` and `verify-run`; see [Running](docs/RUNNING.md). `minute-capture` and `capture` contact the exchanges.

## Coding Style & Naming Conventions

Use four-space indentation, `snake_case` functions/modules, `PascalCase` classes, and `UPPER_CASE` constants. Follow surrounding code; avoid unrelated formatting changes. No formatter or linter is configured. Keep native numeric precision and exact raw bytes; use explicit typed identities and versioned schemas.

## Testing Guidelines

Name tests `test_*.py` and methods `test_<behavior>`. Use synthetic data, temporary directories, and deterministic clocks; venue-facing code is tested against recorded venue replies. HTTP tests require loopback access; live exchange probes remain separate. Cover changed invariants, failure paths and replay determinism. There is no percentage coverage threshold; production acceptance follows `docs/ACCEPTANCE.md`.

## Commit & Pull Request Guidelines

Write imperative subjects that name the behavior change, such as `Reconnect a Bybit route that goes silent`; no Conventional Commits prefix is required. PRs should explain the problem, behavior, validation, remaining limitations, and relevant spec/issue links.

Implement bounded vertical slices that each keep a runnable end-to-end path working.

Review for realistic failures that can lose, corrupt or mislabel data or break a runnable path. Treat events observed in capture or logs, documented venue behavior, and common operational failures as realistic. Track unlikely combinations as issue notes. Choose the simplest design that works for the selected venues and feeds.

## Scope & Delivery

- Write documents for a reader who knows Python and finance and has no computer-science training: short sentences, plain words, and each rare term explained where it first appears. Give each fact one home, and say what was observed and what was not.
- Follow [the collection scope](docs/COLLECTION_SCOPE.md) for the current capture target. Grow it raw-first with explicit gap records. Build derived layers when a concrete research use needs them.
- Make limits configurable, with defaults sized for real use. The collector runs continuously, so duration, frame and byte limits default to unbounded or to values measured from live data.
- Live runs on the Lima VM `dc-acceptance` (6 CPU, 6 GiB): when the run ends or stalls, check `limactl list` and run `limactl stop dc-acceptance` if it is idle. The disk is kept, and `limactl start` restores it in under a minute.
- Count tests as passing only when they finish without errors or warnings, including `ResourceWarning`.

## Agent skills

### Issue tracker

Use GitHub Issues for feature specs, implementation tickets and dependencies. See [issue tracker](docs/agents/issue-tracker.md).

### Triage labels

Use the five default roles. See [triage labels](docs/agents/triage-labels.md).

### Domain docs

Use a single glossary and ADR directory. See [domain docs](docs/agents/domain.md).

### Delivery

- Use `grill-with-docs` for unresolved design decisions, `to-spec` for the agreed feature spec and `to-tickets` for runnable vertical slices with explicit blockers.
- Use `implement` for one slice and `implement-spec` for a ticket graph. Reuse the integration branch named in the spec. Use TDD at existing public seams and link commits and PRs to the relevant issues.
- Review the branch against its base with `code-review`. The Standards review applies the data integrity and runnable-path rules above. The Spec review uses the originating issue and the contracts it references. Resolve findings that block the agreed behavior before merging.
- Keep current readiness and measured evidence in `PLANS.md`. Track work and planning decisions in GitHub Issues. Record durable domain decisions in ADRs.

## Data & Configuration Safety

Never commit credentials, `.env` files, private healthcheck URLs, or raw archives. Give the minute grid and each event config its own data root. Never overwrite immutable evidence, delete raw data to satisfy quotas, or substitute marks for missing quotes. Describe readiness by what was actually run and observed.
