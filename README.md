# Market Pulse

Live market dashboard in plain JavaScript: real-time prices for 6 pairs, a 5-minute price chart, a 20-level order book, a trade tape and a paper-trading ticket.

**Live:** https://markets.aladdinpop.com

## How it stays fast
- One multiplexed WebSocket for ~13 streams (tickers, trades, order book), not one socket per symbol.
- Messages only update in-memory state; the DOM and canvas are painted at most once per animation frame, so a burst of 100+ messages a second never blocks the page.
- Only changed tickers are repainted. The chart is a single canvas path, keeping 5 minutes of trades.
- Switching pairs swaps the order-book subscription on the open socket (SUBSCRIBE/UNSUBSCRIBE), no reconnect.
- Reconnect with exponential backoff and a fallback host.
- Header shows messages/second, feed latency and frames/second.

## Paper trading
Orders carry a unique id; a duplicate (retried click) with the same id is ignored, so one click is never filled twice. No real orders or accounts.

Data: Binance public market-data streams (no API key). Crypto pairs are used because they trade 24/7.

## Reconnects
- `depth20@100ms` sends a full top-20 snapshot every 100 ms, so after a reconnect the first message replaces the whole book (no diff replay needed).
- While disconnected, the book, tape, tickers and chart are dimmed so old data never looks live; the tape and book are cleared on reconnect.
- A watchdog drops a socket that is open but silent for 5 s and reconnects (backoff 0.5 s → 8 s, alternating hosts).

## Tests
`npm test` (Node's built-in runner, no dependencies) covers backoff, host fallback, the stall watchdog and ignoring late events from old sockets.
