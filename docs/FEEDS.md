# Feeds

This document lists where each recorded feed comes from, what is special about it, which feeds were looked at and left out, and the limits of each venue. The [collection scope](COLLECTION_SCOPE.md) says why a feed is recorded. The [specification](../SPEC.md) says how it is stored.

The venue rules below come from the official documentation as read on 23 October and 3 November 2026, unless a line says that we observed it.

## Recorded

### Deribit

REST requests go to `https://www.deribit.com/api/v2/`, the WebSocket connection to `wss://www.deribit.com/ws/api/v2`. Every reply carries the server time in `usOut` (microseconds).

| Data | Request |
|---|---|
| Futures book summary | `public/get_book_summary_by_currency`, `kind=future`, BTC and ETH |
| Indexes | `public/get_index_price` for `btc_usd`, `eth_usd`, `usdt_usd`, `btc_usdt`, `eth_usdt` |
| DVOL, Deribit's volatility index | `public/get_index_price` for `btcdvol_usdc` and `ethdvol_usdc` |
| Perpetual ticker | `public/ticker` for `BTC-PERPETUAL` and `ETH-PERPETUAL` |
| Option and dated-future tickers | WebSocket channel `ticker.<name>.agg2` |
| Instrument list | `public/get_instruments` every minute |

- Contract sizes differ: a future or perpetual can be counted in USD, an option in coins. Look the contract up in the stored instrument list before you compare sizes.
- `mark_iv` is Deribit's own model value. It is not the volatility of the middle between bid and ask.
- Options expire at 08:00 UTC, and new ones are listed around the same time and during the day.

### Bybit

REST requests go to `https://api.bytick.com/`, event streams to `wss://stream.bytick.com`. These are Bybit's alternative addresses. The usual ones, `api.bybit.com` and `stream.bybit.com`, could not be reached from Keng's network.

| Data | Request or topic |
|---|---|
| Option tickers | `/v5/market/tickers`, `category=option`, one request per coin |
| Option order books | `/v5/market/orderbook`, `category=option`, 25 levels |
| Perpetual ticker | `/v5/market/tickers`, `category=linear`, BTCUSDT and ETHUSDT |
| Instrument lists | `/v5/market/instruments-info` every hour |
| Risk-limit tiers | `/v5/market/risk-limit` every hour |
| Option settlement prices | `/v5/market/new-delivery-price` once a day, for USDT and USDC options |
| Liquidations | `/v5/public/linear`, topic `allLiquidation.<symbol>` |
| Option trades | `/v5/public/option`, topics `publicTrade.BTC` and `publicTrade.ETH` |

- Option trades are subscribed by coin, not by option. In each trade, `i` is the trade ID and `S` the side of the trader who took the price. `seq` is not a trade ID, because several trades can share it.

### Binance USDⓈ-M futures

REST requests go to `https://fapi.binance.com/`, the event stream to `wss://fstream.binance.com/market/stream`.

| Data | Request or stream |
|---|---|
| Order book | `/fapi/v1/depth`, `limit=20` |
| Open interest | `/fapi/v1/openInterest` |
| Instrument list | `/fapi/v1/exchangeInfo` every hour |
| Liquidations | `!forceOrder@arr` |

- Binance sends at most one liquidation per symbol per second, so this is not a complete list of liquidations.
- The liquidation stream must use the `/market` address. On 31 October 2026 we saw that `/public` accepts the subscription and then sends nothing.
- The stream can also carry COIN-M contracts (margined in coins). All rows are kept. In each row, `st` tells the two kinds apart.

## Left out

None of these is recorded. Trades, bars and funding that can be downloaded are listed in the [collection scope](COLLECTION_SCOPE.md#not-recorded-because-it-can-be-downloaded).

| Venue | Feed | Reason |
|---|---|---|
| Deribit | Option order books every 100 ms, `book.<name>.none.20.100ms` | order-book detail is out of scope; the ticker has the best bid and ask with size |
| Deribit | Option tickers every 100 ms, `ticker.<name>.100ms` | replaced by the last ticker before each minute |
| Deribit | Option trades, `trades.option.<currency>.100ms` | downloadable |
| Deribit | Index stream, `deribit_price_index.<index>` | replaced by the index read each minute |
| Deribit | Futures order books and tickers every 100 ms | order-book detail is out of scope |
| Deribit | USDC options and their indexes | nearly all liquidity is in the inverse options |
| Deribit | Combos (several options traded as one) and spot | outside the option research |
| Deribit | Order-by-order data for institutions | needs a private agreement; order-book detail is out of scope |
| Binance | `bookTicker` and `depth20@100ms` | replaced by the order book read each minute |
| Binance | `aggTrade` | downloadable |
| Binance | Mark price, index and funding streams | downloadable |
| Binance | Options | low liquidity; decided on 30 October 2026 |
| Binance | Spot and COIN-M futures | outside the USDⓈ-M trading universe |
| Binance | Order books with retail-only orders (RPI) | order-book detail is out of scope |
| Bybit | Option tickers over WebSocket, `tickers.<symbol>` | replaced by the tickers read each minute |
| Bybit | Order books of the other options | trading cost matters only near the money and for short expiries |
| Bybit | Perpetual order books and trades | downloadable |
| Bybit | Spot, inverse contracts and spreads | outside the option research |
| Bybit | Insurance, forced-deleveraging and price-limit data; RPI order books | outside the option research |

An outside library, Cryptofeed, was also looked at and not adopted; see [the assessment](CRYPTOFEED_EVALUATION.md).

## Venue limits

| Venue | Limit | What the collector does |
|---|---|---|
| Binance REST | 2,400 request weight per minute for each IP address, shared with every other program there | 25 requests per second; an order book costs 2 and an open interest 1, so 100 symbols cost 300; keeps 300 for the trading bot |
| Binance WebSocket | a connection is closed after 24 hours | reconnects and records the gap; at most one connection attempt every 5 seconds |
| Bybit REST | 600 requests in 5 seconds for each IP address | at most 10 requests per second. Even so, Bybit answered one request with `retCode 10006` (rate limit) on 6 December 2026 at 08:05 UTC |
| Bybit WebSocket | closed when the client stays silent | sends a ping every 20 seconds |
| Deribit | 32 connections for each IP address; REST costs credits that depend on the account | at most 10 requests per second and one instrument list per second; subscribes up to 500 channels per message |

When a venue answers "too many requests", the grid waits as long as the venue asks, also across a restart, or about one second when the venue names no time. For Binance it sends nothing more in that minute.

## Sources

- Deribit: [market data](https://docs.deribit.com/articles/market-data-collection-best-practices), [options](https://docs.deribit.com/articles/options-data-collection-best-practices), [connections](https://docs.deribit.com/articles/connection-management-best-practices)
- Binance: [connecting](https://developers.binance.com/docs/derivatives/usds-margined-futures/websocket-market-streams/Connect), [USDⓈ-M and COIN-M on one stream, shared limits](https://developers.binance.com/docs/derivatives/coin-margined-futures/Important-CM-UM-Integration-Notice)
- Bybit: [instruments](https://bybit-exchange.github.io/docs/v5/market/instrument), [order books](https://bybit-exchange.github.io/docs/v5/websocket/public/orderbook), [trades](https://bybit-exchange.github.io/docs/v5/websocket/public/trade), [tickers](https://bybit-exchange.github.io/docs/v5/websocket/public/ticker), [liquidations](https://bybit-exchange.github.io/docs/v5/websocket/public/all-liquidation), [limits](https://bybit-exchange.github.io/docs/v5/rate-limit)

Checksums and dates of the pages we saved: [October review](source-evidence.json), [Binance streams](binance-selected-source-evidence.json) (with the origin of the test replies), [Bybit streams](bybit-source-evidence.json). The October review also lists the pages behind the feeds that were left out.
