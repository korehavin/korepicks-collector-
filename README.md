# korepicks collector

Listens to Kraken's public XBT/USD stream (order book and trades) and sends a signed
summary to korepicks every 5 seconds. It is read-only: no exchange account, no orders.

## Settings (environment variables)

| Name | Value |
| --- | --- |
| `KOREPICKS_URL` | `https://bitcoin-and-nasdaq-beacon.lovable.app` |
| `ORDERFLOW_COLLECTOR_SECRET` | The same value saved in korepicks |
| `REPORT_SECONDS` | Optional. Seconds between reports, default 5, minimum 3 |

Needs Node 22 or newer. Start with `npm start`. No packages to install.

## What it handles

- Order book: snapshot plus updates, checked against Kraken's checksum on every update.
  A mismatch means an update was missed: it is counted and the book is reloaded.
- Trades: trade ids are consecutive. A hole is counted, and any window that reaches
  back past the hole is reported as incomplete, so korepicks will not use it.
- Disconnects or 15 seconds of silence: reconnects, waiting 1 s up to 30 s between tries.
- No new exchange data since the last report: sends nothing. It never invents a figure.
- After a start or reconnect, the 5-minute window takes up to 5 minutes to become complete.

`DRY_RUN=1 npm start` prints reports instead of sending them.
