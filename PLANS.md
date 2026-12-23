# Status and evidence

This document says what has been observed, what has not, and what comes next. The contracts are in [SPEC.md](SPEC.md).

## Now (23 December 2026)

- Both live paths work: the minute grid, and the Binance and Bybit event streams.
- Nothing is recording. The Lima VM is stopped and there is no server. The data has no free history, so every day without a run is lost.
- The cleanup is finished on the branch `cleanup` ([PR #18](https://github.com/KengThanabadee/data-collector/pull/18)) and waits for a review of the whole branch and Keng's approval.

## Observed on live markets

Two runs of a little over an hour across 08:00 UTC, on the Lima VM `dc-acceptance`, both passed the [one-hour test](docs/ACCEPTANCE.md#2-the-one-hour-live-run). Each run was the minute grid and both event streams together, with the code from before the cleanup.

| | 10 November | 12 November |
|---|---|---|
| Commit | `76fbe15` | `677a3e5` |
| Minutes recorded | 62, no gap (07:42–08:43 UTC) | 62, no gap (07:53–08:54 UTC) |
| Requests per minute | 315, all `ok` | 315, all `ok` |
| New options subscribed | 92 of 92 | 138 of 138 |
| Expired options unsubscribed | 110 of 110 | 120 of 120 |
| Event runs | both verified, data on all five topics | both verified, data on all five topics |
| Peak memory, all programs together | 195.5 MiB | 205.4 MiB |
| Peak CPU | 51.7% of one core | 43.6% of one core |
| Binance budget used per minute | 300, twice 301 | 300, twice 301 |
| Upper bound of the clock error | 72.9 ms | 56.1 ms |
| Evidence on the VM | `~/dc-minute-acceptance-20261110T074026Z` | `~/dc-minute-acceptance-20261112T074810Z` |

Scaled up from the second run, the disk fills by about 3.8 GB a day for the minute grid, 83 MB for the Binance events and 145 MB for the Bybit events. The minute files and the hourly journals are both counted.

## Not observed yet

- **A whole day.** The longest run of the present collector was 66 minutes. No live day has been sealed, copied away or deleted, so the size of a sealed day is unknown. Tests cover these steps with small made-up archives.
- **A server.** Every live run was on the VM on Keng's Mac.
- **The code after the cleanup on a live market.** The golden tests show that it writes the same files from the same replies.
- **The end of a long event run.** The stop at 10,000 segments (about 7 days) and the stop at 127 connection attempts were tried in December with fake connections, not on a live run. So was a clean stop after 8,800 segments, as many as in 6 days, which `verify-run` could read.
- **A real crash or outage.** Tests kill a program and recover its data, but no live run was killed.

## The cleanup of December 2026

The repository held two retired designs beside the working collector: the original Deribit program (`option_collector`) and the recorder of every order-book change. Spec [#10](https://github.com/KengThanabadee/data-collector/issues/10) removed both. The last commit before the cleanup has the tag `pre-cleanup-2026-11`.

- **What is recorded and every file format stayed the same.** `tests/test_golden.py` compares new output with archives written by the tagged code.
- **The program shrank from about 17,400 to 6,000 lines**, and the tests from about 15,000 to 5,100 lines. There are now 208 tests.
- **Names:** one package `data-collector`, version 0.2.0, and the configs `binance-events.toml` and `bybit-events.toml`.
- **What the tag is for:** use a checkout of it to read archives of the Deribit program, to verify other old kinds of run, and to read the removed documents and the notes on the old order-book runs. trading-bot's `bot.convert` needs it too.

```sh
git show pre-cleanup-2026-11:PLANS.md
```

## Next

1. Review the whole `cleanup` branch and merge PR #18 when Keng approves.
2. Refactor. The cleanup moved and deleted code without redesigning it.
3. Decide on a server, and with it the open points in the [collection scope](docs/COLLECTION_SCOPE.md#open). Then pass the [gates for unattended running](docs/ACCEPTANCE.md#3-before-it-runs-unattended).

## Known limits to solve before a server

- Nothing restarts a program, sends an alarm or copies data away.
- Deleting old minutes needs the recorder stopped, so each deletion costs some minutes.
- An event run that reaches about 7 days ends as failed and needs the [recovery step](docs/RUNNING.md#recover-a-run). `verify-run` cannot read it.
- A network outage of about an hour ends a Bybit run, and about two hours a Binance run, because failed connection attempts use up the limit of 127.
- The minute grid does not check the free disk space or the clock.

## Notes

- The launcher for the acceptance run was a temporary file and is gone. It must be rebuilt, with the new config names, before the next live run.
- The branch `docs/consolidate` (worktree `~/Developer/data-collector-docs`, 1 November) reorganised the old documents and was never merged. The rewrite of December 2026 replaces it.
- orchestrator's contracts index still points to `docs/v2/`; the documents are now in `docs/`.

## Research

Research feasibility now has actual constructed data and fitted models, superseding the earlier API-only consultation. See [measured sufficiency and limits](docs/RESEARCH_DATA_SUFFICIENCY.md), [label-quality evidence](docs/research_label_quality_metrics.json) and the [companion notebook](experiments/research_data_sufficiency.ipynb).

- [x] Inspect primary-paper equations and reconcile independent methodology/source/skeptical reviews.
- [x] Predeclare a 72-date historical sample and chronological partitions; preserve 288 replay responses and causal historical cohorts.
- [x] Construct 2,513 same-contract one-hour observations and calculate explicit BS/SM plus a training-calibrated HW-style benchmark.
- [x] Fit a small residual ML model with training-only normalization and chronological validation/evaluation.
- [x] Investigate surprising labels: 22 wide exit quotes dominate broad-panel error. Construct an entry-OTM subset of 1,335 observations, with scores explicitly exploratory after the broad evaluation was viewed.
- [x] Download/audit a full free session: ten focal contracts, 16 consecutive hourly states, 150 pairs and ten complete 15-hour gross dynamic ledgers. Reconcile overlapping prices with replay data.
- [x] Assess effective time blocks, learning-window sensitivity, quote-band uncertainty and source access/size constraints. No ML-superiority or universal sample-sufficiency claim.
- [ ] Freeze the user's final adjusted-delta equation, horizon, accounting, valuation and research population before formal model comparison.
- [ ] If broader claims require continuous everyday data, qualify the corresponding source/hedge history and access terms; current free dates are isolated sessions.
- [ ] Reserve a fresh final holdout after the exploratory design choices; add funding/fees/execution assumptions only with matching evidence.

The investigation supports a scoped BTC small-model study; it does not complete the eventual research dataset or prove adequacy for every ML specification. No account, trial, subscription, publication or deployment was performed. These research steps remain separate from collector production acceptance.
