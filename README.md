# l2-orderbook

A data pipeline that captures Coinbase's live BTC-USD Level 2 order book feed, rebuilds the book in
memory, and archives it to Parquet. Each job is one small Python service, and Redpanda topics
connect them.

[![Tests](https://github.com/yzha212/l2-orderbook/actions/workflows/tests.yml/badge.svg)](https://github.com/yzha212/l2-orderbook/actions/workflows/tests.yml)
![Python 3.14](https://img.shields.io/badge/python-3.14-blue)

![Live dashboard: the top 10 bids and asks for BTC-USD, repainted 10 times a second](assets/dashboard.gif)

*The dashboard (`docker compose run --rm dashboard`) is only a window for watching the pipeline
work: the top 10 price levels on each side, the spread, and how old the book is. `docker compose up`
does not start it, it writes nothing, and the pipeline runs the same without it.*

## What it does

- **Captures** every WebSocket frame from Coinbase Advanced Trade (`level2` + `heartbeats`) byte for
  byte, before any parsing.
- **Checks** the exchange's `sequence_num` on every frame, so a missed frame is named, not hidden.
- **Rebuilds** the full order book: it loads a snapshot, then applies each update. A size of 0
  removes a price level.
- **Publishes** the top 10 levels on each side every 100 ms.
- **Archives** the top 10 as Parquet and the raw frames as NDJSON + zstd, one file per 15 minutes each.
- **Shows** the book live in the terminal, 10 frames a second.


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

#### Schema

`tools/query.py` gives two views over the Parquet files. Each row is one published book, and there
are 10 a second. Times are UTC.

`book` has every column (47):

| Column | Type | What it holds |
|---|---|---|
| `kafka_offset` | BIGINT | the record's position in `l2.book.btc-usd`; unique, so it identifies the row |
| `sequence_num` | BIGINT | Coinbase's `sequence_num` of the last frame applied to the book |
| `timestamp` | TIMESTAMPTZ | Coinbase's time on that frame |
| `published_at` | TIMESTAMPTZ | when the book builder published the record |
| `doubtful` | BOOLEAN | true from the first missed `sequence_num` on |
| `bid_px_00`…`09`, `bid_sz_00`…`09`, `ask_px_00`…`09`, `ask_sz_00`…`09` | DECIMAL(18,8) | price and size of 10 levels a side; `00` is the best; a missing level is NULL |
| `symbol`, `date` | VARCHAR, DATE | from the folder names; `WHERE date = …` skips other days' files |

`book_l1` has the best level only: `published_at`, `timestamp`, `doubtful`, `best_bid`, `best_ask`,
`spread`, `mid` (a DOUBLE; the rest stay exact decimals), `best_bid_size`, `best_ask_size`,
`symbol`, `date`.

Each file also carries `l2.*` metadata, such as its row count, offsets, and doubtful and crossed
rows. Read it with `parquet_kv_metadata()`.

## Tests

```sh
python3.14 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m pytest
```

GitHub Actions runs them on every push and pull request.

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
- The book builder saves no read position currently.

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
