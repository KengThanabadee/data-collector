# Collection scope

Decided by Keng on 8 November 2026. This file says what Data Collector records and why. It replaces the scope of 31 October, which recorded order books every 100 ms; [ADR 0001](adr/0001-minute-grid-instead-of-continuous-books.md) gives the reason for the change.

## Principle

- Record live everything that has no free history, on one 1-minute grid shared by Deribit, Bybit and Binance. Anything a venue lets us download later is left out.
- Keep raw bytes and explicit gaps. A minute that cannot be recorded is written as a gap and never backfilled.
- Research covers options and volatility on Deribit BTC/ETH and stat arb on Binance USDⓈ-M perps; features may cross between them. Trading uses Bybit options (portfolio margin) hedged with Bybit perps, and Binance perp stat arb, at a 5–15 minute horizon (maybe 1 minute later).
- Trading cost comes from Bybit and Binance; research cost comes from Binance and Deribit.
- Order-book microstructure (imbalance and similar signals) is out of scope, so no 100 ms stream is recorded.

## Consumers

| Consumer | Uses |
|---|---|
| trading-bot | features and cost data from the minute grid and event streams |
| crypto-options-analytics | the recorded history, together with the downloadable history listed under "Not recorded" |

## Recorded every minute

Requests go out at :00 UTC, about 315 in each minute: Binance 200, Bybit 104 and Deribit 11. The Deribit tickers of options and dated futures come over a WebSocket connection instead, and the last one before :00 is kept.

| Venue | Data |
|---|---|
| Deribit | Ticker for every BTC/ETH inverse option and dated future (WebSocket) |
| Deribit | Futures book summary, BTC and ETH |
| Deribit | Indexes `btc_usd`, `eth_usd`, `usdt_usd`, `btc_usdt`, `eth_usdt` |
| Deribit | DVOL, BTC and ETH |
| Deribit | `BTC-PERPETUAL` and `ETH-PERPETUAL` ticker |
| Bybit | Option tickers, BTC and ETH |
| Bybit | Order book, 25 levels, for about 100 options near the money with short expiries |
| Bybit | BTC and ETH perp ticker |
| Binance USDⓈ-M | Order book, 20 levels, and open interest for about 100 symbols |

"BTC/ETH option" on Deribit means the instruments listed under currency BTC or ETH (the inverse options). USDC options are left out.

## Recorded as event streams

| Venue | Stream | Note |
|---|---|---|
| Binance USDⓈ-M | `!forceOrder@arr` | liquidations of all symbols; Binance sends at most one per symbol per second |
| Bybit linear | `allLiquidation.<symbol>` | liquidations of the hedge perps, BTCUSDT and ETHUSDT |
| Bybit option | `publicTrade.<baseCoin>` | BTC and ETH option trades; there is no free history of them |

## Recorded on change or daily

- Instrument lists of all venues, stored when they change.
- Bybit risk-limit tiers of the hedge perps, stored when they change.
- Bybit option settlement prices, once a day. The venue keeps only the latest 200 days.

## Not recorded, because it can be downloaded

| Data | Source |
|---|---|
| Deribit option, perp, block and combo trades | history.deribit.com |
| Deribit funding, 1-minute bars, delivery prices | `get_funding_rate_history`, `get_tradingview_chart_data`, `get_delivery_prices` |
| Deribit expired instruments | history.deribit.com `get_instruments?expired=true` (checked 31 October 2026: 124,759 expired BTC options) |
| Deribit DVOL, long history | `get_volatility_index_data` (the 1-minute series reaches only about 4–6 months back, which is why DVOL is also recorded each minute) |
| Binance klines, aggTrades, funding, mark/index/premium, 5-minute metrics, bookDepth | data.binance.vision |
| Bybit perp order books | quote-saver.bycsi.com (ob200) |
| Bybit perp trades | public.bybit.com |
| Bybit klines | `/v5/market/*kline`, 1,000 rows per request, back to 2020 |
| Bybit funding | `/v5/market/funding/history`, 200 rows per request |

[FEEDS.md](FEEDS.md#left-out) lists every other feed that was left out, with its reason.

## Requirements

The [specification](../SPEC.md) describes how the grid, the gaps, the daily files and the Binance request budget work. [ACCEPTANCE.md](ACCEPTANCE.md) says what must pass.

## Open

- VPS, decided last: Ubuntu 24.04, chrony, a reproducible install so the host can change within an hour, an external dead-man's switch to Keng's phone, and a nightly offsite backup with a monthly restore test. Candidates: Oracle Free (unconfirmed), Contabo, Vultr Tokyo.
- Trading-bot host: a separate paid VPS with a reserved IP and a watchdog that flattens positions, decided later.
- Bybit API trading from a foreign server with a Thai-KYC account (Keng expects it works; unverified), and the Thai tax and legal view.
- Bybit depth selection for production. The default is 50 BTC and 50 ETH options from the two nearest expiries, chosen again every hour.
- Deadline for new Deribit listings. By default the list is read every minute and a new instrument is subscribed before the next minute.
- Binance symbols for production. The default is a fixed list: the top 100 USDT perps by 24-hour volume on 8 November 2026.

## Affected elsewhere

- **trading-bot:** `bot.convert` reads exports of the old 100 ms captures. It needs a reader for the minute grid; trading-bot builds that itself.
- **orchestrator:** its contracts index must point to this file under `docs/`.
