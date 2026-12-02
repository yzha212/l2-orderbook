# l2-orderbook

Captures Coinbase's live BTC-USD Level 2 order book feed, rebuilds the book in memory, and archives
it to Parquet. Each job is one small Python service, and Redpanda topics connect them.

[![Tests](https://github.com/yzha212/l2-orderbook/actions/workflows/tests.yml/badge.svg)](https://github.com/yzha212/l2-orderbook/actions/workflows/tests.yml)
![Python 3.14](https://img.shields.io/badge/python-3.14-blue)

![Live dashboard: the top 10 bids and asks for BTC-USD, repainted 10 times a second](assets/dashboard.gif)

*The live dashboard (`docker compose run --rm dashboard`): top 10 price levels on each side, the
spread, and how old the book is.*

## What it does

- **Captures** every WebSocket frame from Coinbase Advanced Trade (`level2` + `heartbeats`) byte for
  byte, before any parsing.
- **Checks** the exchange's `sequence_num` on every frame, so a missed frame is named, not hidden.
- **Rebuilds** the full order book: it loads a snapshot, then applies each update. A size of 0
  removes a price level.
- **Publishes** the top 10 levels on each side every 100 ms.
- **Archives** the top 10 as Parquet and the raw frames as NDJSON + zstd, one file per 15 minutes each.
- **Shows** the book live in the terminal, 10 frames a second.

## Measured performance

One hour of live traffic on 2026-11-20 (21:34–22:34 UTC). All services ran in Docker on a laptop
with an Intel i7-12800H. The numbers come from the book builder's progress log and from each
Parquet file's metadata.

| Measure | Result |
|---|---|
| Messages (WebSocket frames) handled | **19.95 / s**: 71,797 in one hour. This is the rate Coinbase sent; the builder never fell behind. |
| Time per message | **0.286 ms** average: 0.036 ms to decode and 0.250 ms to apply to the book |
| Headroom | about **3,500 messages / s** if the builder did nothing else (1000 ÷ 0.286) |
| Slowest messages | 58 ms and 52 ms, both full-book snapshots (3.9 MB, ~34,900 price levels). Every other message took 4 ms or less. |
| Parquet file, 15 minutes (9,000 rows) | **430–653 KiB**, 543 KiB on average (62 bytes a row): about 51 MiB a day |

| Parquet file (UTC) | Rows | Size | Bytes per row |
|---|---|---|---|
| 21:30 (partial, the run started at 21:34) | 6,465 | 543 KiB | 86.0 |
| 21:45 | 9,000 | 653 KiB | 74.3 |
| 22:00 | 9,000 | 620 KiB | 70.5 |
| 22:15 | 9,000 | 471 KiB | 53.6 |
| 22:30 | 9,000 | 430 KiB | 48.9 |

Quieter quarter hours compress better: in 22:15 and 22:30 the best price changed about 900 times,
against about 1,900 times in each earlier quarter hour. The times above are 5-second averages from
the log, not percentiles.

## Architecture

```
Coinbase Advanced Trade WebSocket   (BTC-USD: level2 + heartbeats)
        |
      ingest                          every frame, byte for byte
        |
  l2.raw.btc-usd                      Redpanda topic, kept 24 h
        |
        +--> raw archiver  ---------> raw/        NDJSON + zstd, one file per 15 min
        |
        +--> book builder             full book from snapshot + updates, sequence check
                |
          l2.book.btc-usd             top 10 every 100 ms, kept 24 h
                |
                +--> dashboard        live terminal ladder, 10 frames/s
                |
                +--> book archiver -> data/book/  Parquet, one file per 15 min
```

| Service | Code | Reads | Writes |
|---|---|---|---|
| ingest | `src/ingest/main.py` | Coinbase WebSocket | `l2.raw.btc-usd` |
| raw archiver | `src/raw_archive/main.py` | `l2.raw.btc-usd` | `raw/symbol=BTC-USD/date=…/*.ndjson.zst` |
| book builder | `src/book/main.py`, `src/book/book.py` | `l2.raw.btc-usd` | `l2.book.btc-usd` |
| dashboard | `src/dashboard/main.py` | `l2.book.btc-usd` | the terminal |
| book archiver | `src/book_archive/main.py` | `l2.book.btc-usd` | `data/book/symbol=BTC-USD/date=…/*.parquet` |

All parsing goes through `src/decode/messages.py`. The full design is in
[docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Quick start

You need Docker with Compose. No Coinbase API key is needed: `level2` and `heartbeats` are public.

```sh
git clone https://github.com/yzha212/l2-orderbook.git && cd l2-orderbook
docker compose up -d --build          # broker, topics, ingest, book builder, both archivers
docker compose logs -f book           # one progress line every 5 seconds
docker compose run --rm dashboard     # live top-10 ladder; Ctrl+C to leave
```

- Redpanda Console (topics and consumer groups): <http://localhost:8080>
- Stop everything: `docker compose stop`

### Query the archive

The Parquet files are queried with DuckDB through `tools/query.py`. DuckDB runs on your own machine,
so it is not part of `requirements.txt`. Set up the local virtual environment first (see Tests below).

```sh
.venv/bin/pip install duckdb==1.5.5
.venv/bin/python tools/query.py "SELECT * FROM book_l1 ORDER BY published_at DESC LIMIT 5"
.venv/bin/python tools/query.py "SELECT file_name, num_rows, file_size_bytes FROM parquet_file_metadata('data/book/symbol=*/date=*/*.parquet')"
```

`.venv/bin/python -i tools/query.py` opens an interactive prompt with the views ready. See
[tools/duckdb_init.sql](tools/duckdb_init.sql) for more example queries.

## Tests

```sh
python3.14 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest
```

The 159 unit tests need no network and no broker. GitHub Actions runs them on every push and pull
request.

## Project layout

```
src/
  ingest/        WebSocket -> l2.raw.btc-usd
  decode/        raw JSON -> typed messages (the only place JSON is parsed)
  book/          the in-memory order book and the service that builds it
  dashboard/     live terminal view
  book_archive/  top 10 -> Parquet
  raw_archive/   raw frames -> NDJSON + zstd
tests/           pytest, mirroring src/
tools/           DuckDB helpers for the Parquet archive
docs/            architecture
```

## Design choices

- **Raw first.** Frames are stored before anything parses them, so the book can always be rebuilt
  from `raw/`, even after a bug in the parser.
- **No floats.** Prices and sizes stay exact decimals all the way to the Parquet columns.
- **Doubt is visible.** A missed `sequence_num` marks every record published after it as `doubtful`.
- **No half-written files.** Each archive file is written, flushed to disk and renamed into place.
  Only then is the read position saved, so a crash means the bucket is written again, not lost.

## Scope and limits

- One symbol (BTC-USD) and one Redpanda broker.
- The book builder saves no read position. A restart replays the raw topic from its oldest record to
  find a snapshot.
- Times per message are 5-second averages, so the median and the slowest 1% are not known.

## Future work

**Fresh snapshot on demand**
- Clear the `doubtful` flag when a new snapshot loads. Today it stays set for the rest of the run.
- When `sequence_num` jumps, ingest subscribes again to get a fresh snapshot (Coinbase sends one on
  every subscribe), as [cryptofeed](https://github.com/bmoscon/cryptofeed) does.
- Reconnect when heartbeats stop, not only when the socket drops.

**Order book validation**
- Treat a crossed book (best bid at or above best ask) as a fault: mark it doubtful and get a fresh
  snapshot.
- Show crossed books, negative sizes and skipped updates in the 5-second progress line, not only at
  shutdown.
- Every few minutes, compare the top of the book with Coinbase's public REST order book.
- Rebuild the book from `raw/` and check that it matches `data/book/` row for row.

**Other**
- Measure time per message as percentiles (p50, p99).
- More than one symbol.
