# Data Collector

A recorder of public crypto market data from Deribit, Bybit and Binance. It records what **cannot be downloaded later**: option prices, order books and liquidations. Anything a venue offers as history, such as most trades, price bars and funding, is left out.

It keeps every reply exactly as the venue sent it, with the time it arrived. When a minute or a connection is missed, it writes that down as a gap instead of hiding it.

> **Status, December 2026:** both parts passed a one-hour live test on 10 and 12 November 2026. The collector has not yet recorded a whole day, and it has not run on a server. It is not running now. [PLANS.md](PLANS.md) has the evidence.

## What it records

**Minute grid.** At every full UTC minute, it records the state of all three venues:

| Venue | Data |
|---|---|
| Deribit | ticker of every BTC and ETH option and dated future, perpetual tickers, futures summary, five price indexes, DVOL (the volatility index) |
| Bybit | tickers of all BTC and ETH options, order books of about 100 options near the money, perpetual tickers |
| Binance futures | order book and open interest of about 100 symbols |

**Event streams.** It records single events as they happen: liquidations on Binance and Bybit, and Bybit option trades.

It also stores the venues' instrument lists and Bybit's risk limits when they change, and Bybit's option settlement prices once a day. The [collection scope](docs/COLLECTION_SCOPE.md) gives the reason for each choice, and [Feeds](docs/FEEDS.md) lists what was left out.

## How it works

The two parts are separate programs. Each has its own data folder.

```mermaid
flowchart TB
    subgraph GRID["Minute grid: minute-capture"]
        direction LR
        W["Deribit WebSocket<br/>last ticker of each option<br/>and dated future"] --> M
        R["Requests at :00 UTC<br/>Deribit, Bybit, Binance"] --> M["Minute folder<br/>raw replies and an index<br/>of every request"]
        M --> H["Hourly journal"]
        H --> D["Sealed day<br/>one compressed file<br/>and its checksums"]
        D --> RD["minute-read"]
    end
    subgraph EVENTS["Event streams: capture, one per venue"]
        direction LR
        B["Binance<br/>liquidations"] --> L["Write-ahead log<br/>saved to disk first"]
        Y["Bybit<br/>liquidations and<br/>option trades"] --> L
        L --> S["Compressed segments<br/>with checksums"]
        S --> V["verify-run<br/>check and export"]
    end
    GRID ~~~ EVENTS
```

- **Exact bytes.** Prices are stored as the venue wrote them, so no digit is lost.
- **Saved before counted.** Data counts as recorded only once it is on the disk. After a crash, everything counted can still be read.
- **Gaps are data.** Each minute lists every request it should have made and how it ended: `ok`, `error`, `timeout` or `missed`. While the program runs, each lost connection is recorded with its start and end. Gaps are never filled in later.
- **Checksums everywhere.** A checksum is a fingerprint of a file. Reading compares it first, so damaged data is noticed.

## Quick start

You need Python 3.12 and the `zstd` command. Every feed is public, so no API key is needed.

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.lock
.venv/bin/python -m unittest discover -s tests
```

The tests take about two minutes and never contact an exchange.

Record one minute and read it back. Replace the time with the minute of your run, in UTC:

```sh
.venv/bin/python -m data_collector minute-capture --data-root data/minute-grid --minutes 1
.venv/bin/python -m data_collector minute-read --data-root data/minute-grid --slot 2026-11-08T07:21:00Z
```

Record events. This part needs Linux with chrony, a program that keeps the clock right:

```sh
.venv/bin/python -m data_collector capture --config config/bybit-events.toml
.venv/bin/python -m data_collector verify-run RUN_ROOT
```

Press Ctrl-C to stop. `RUN_ROOT` is the folder that `capture` prints at the end.

## Before a long run

- An event run stops by itself after about 7 days, after 127 connection attempts, or when the network is down for about an hour (Bybit) or two (Binance). Nothing starts it again.
- A run that was killed, or that reached the 7 days, needs a [recovery step](docs/RUNNING.md#recover-a-run) before you can read it.
- The disk fills by about 4 to 5 GB a day, more when more options are listed. Deleting old minutes needs the recorder stopped, and the minutes missed meanwhile become gaps.

[Running](docs/RUNNING.md) explains each of these.

## Documents

| Document | What it answers |
|---|---|
| [Running](docs/RUNNING.md) | how to start, stop, check and recover |
| [Specification](SPEC.md) | what each file means and what is guaranteed |
| [Collection scope](docs/COLLECTION_SCOPE.md) | what is recorded, and why |
| [Feeds](docs/FEEDS.md) | where each feed comes from, venue limits, what was left out |
| [Acceptance](docs/ACCEPTANCE.md) | what must pass before it runs unattended |
| [Plans](PLANS.md) | what has been observed, what is next |
| [Glossary](GLOSSARY.md) and [ADR 0001](docs/adr/0001-minute-grid-instead-of-continuous-books.md) | the project's words, and why it records minutes and not every order-book change |
| [Data for options research](docs/RESEARCH_DATA_SUFFICIENCY.md), [feasibility](docs/RESEARCH_FEASIBILITY.md), [decision](docs/RESEARCH_DECISION.md) | research from October 2026 on which data an options study needs |
| [Deribit API experiments](docs/EXPERIMENT_REPORT.md) | measurements from October 2026, in Thai |

## Folders

| Folder | Contents |
|---|---|
| `data_collector/` | the program, about 6,000 lines |
| `tests/` | the tests, with recorded venue replies |
| `config/` | one config per event-stream venue |
| `experiments/` | research notebooks and earlier probes |
| `data/` | recordings; never committed |

The repository once held two earlier designs: a Deribit-only program and a recorder of every order-book change. Both were removed in December 2026. Their code, documents and readers are at the tag `pre-cleanup-2026-11`.
