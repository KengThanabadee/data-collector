# Acceptance

This document says what must pass, and when. [PLANS.md](../PLANS.md) says what has passed.

## 1. Every change to the code

- `tests/test_golden.py` passes. It proves that new files match the archives written before the cleanup, and that those archives still read back.
- The full test suite passes without an error or a warning.

These tests use recorded replies and fake connections. They show that the code does what we meant. They do not show that a venue still behaves the same.

## 2. The one-hour live run

Needed after a change to what is captured or to how the collector talks to a venue. Run the minute grid and both event streams together for at least an hour across 08:00 UTC, when Deribit options expire. Use the Lima VM `dc-acceptance` until there is a server.

**The run fails if any of these is true:**

- a minute is neither recorded nor written as a gap;
- the index of a minute leaves out an expected request;
- an option listed during the run is not subscribed;
- an option that expired at 08:00 UTC is not unsubscribed.

**Write down, without a pass mark:** the `verify-run` result of both event runs, bytes per day, peak memory and CPU, and the Binance request budget used per minute.

## 3. Before it runs unattended

No step here has passed yet. Each one runs on the server that will do the work, with the code, configs and symbol list that will be used. Note the commit and keep the configs with the results.

| Gate | Pass condition |
|---|---|
| Whole day | At least 24 hours of the minute grid and both event streams. The day seals and verifies at midnight UTC. Every gap has a reason, and the results name any feed that was not tested. |
| Resources | CPU stays at or below 70% of the server for 95% of the time. Memory does not keep growing. The measured growth leaves at least 7 days of free disk space. |
| Faults | Kill each program, cut the network and fill the disk. Everything that was confirmed as saved can be read or recovered, and each loss shows as a gap or a failed run. Recovering twice gives the same result. |
| Copy and restore | Copy a sealed day and a finished event run to another machine. Restore them there without the original disk, and check that the checksums match. Restoring up to 10 GiB takes at most 4 hours, and a replacement server records again within 1 hour. |

A kill test shows what survives when a program dies. It does not show what survives a power cut, so do not claim that without its own test.

Two things must be decided before the whole-day gate: which share of minutes must be good, and how an event run is restarted before its limit of about 7 days.
