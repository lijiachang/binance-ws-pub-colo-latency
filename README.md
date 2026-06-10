# Binance WS Pub vs Colo Latency Benchmark

Measure and **compare** per-connection latency for Binance Futures `bookTicker` across two endpoints
side by side:

- **pub** — public endpoint `wss://fstream.binance.com`
- **colo** — colo / market-maker endpoint `wss://fstream-mm.binance.com`

Each endpoint is driven by N parallel WebSockets. The tool records HDR histograms, prints periodic
summaries tagged `[pub]` / `[colo]`, and optionally exports 1-second window stats to CSV for plotting.

## Build

```
cargo build --release
```

## Run examples

- 10 pub + 10 colo connections, BTCUSDT only, run 2 minutes, print every 5s, export per-second windows:

```
cargo run --release -- \
  --pub-connections 10 \
  --colo-connections 10 \
  --symbol BTCUSDT \
  --duration-secs 120 \
  --print-interval-secs 5 \
  --latency-unit us \
  --window-csv out.csv
```

- High volume (all symbols):

```
cargo run --release -- --pub-connections 10 --colo-connections 10 --all --duration-secs 60 --latency-unit ns --window-csv out.csv
```

- Only one side (e.g. pub only): set the other to 0:

```
cargo run --release -- --pub-connections 10 --colo-connections 0 --duration-secs 60 --window-csv out.csv
```

Notes:
- `--pub-ws-base` (default `wss://fstream.binance.com`) and `--colo-ws-base`
  (default `wss://fstream-mm.binance.com`) override the endpoints.
- The colo endpoint typically requires your source IP to be allowlisted; from a non-allowlisted host
  the colo connections may fail to connect (the readers auto-reconnect, so colo rows simply stay empty).
- `--latency-unit` controls display and CSV units for latency percentiles: `ms|us|ns` (default: `us`).
- `--all` is very high volume; start with a single symbol first.
- App-level ping is enabled by default (`--ping-interval-secs 15`). Disable with `--ping-interval-secs 0`.

## Time synchronization

At startup the tool performs a **one-shot** clock calibration against
`https://fapi.binance.com/fapi/v1/time`: 5 probes, picking the offset from the probe with the lowest
RTT and applying a midpoint-RTT correction. One-way latency is computed as
`recv_time(server_clock) − event_time`. There is no periodic refresh, so for very long runs clock drift
can accumulate — keep runs to the order of minutes for best accuracy.

## Output

- Periodic summary lines show cumulative p50/p90/p99 and max per connection, tagged with `[pub]`/`[colo]`.
- If `--window-csv` is specified, a CSV with per-second window stats is written at exit.

CSV columns:
```
ts_epoch_ms,conn_id,conn_type,count,drops,p50_<unit>,p90_<unit>,p99_<unit>,max_<unit>
```
Where `<unit>` is `ms`, `us`, or `ns` depending on `--latency-unit` (the `ts_epoch_ms` reference column
stays in milliseconds), and `conn_type` is `pub` or `colo`.

## Plot

Requires Python 3 and `matplotlib`.

```
python3 scripts/plot_latency.py out.csv --out latency
# or specify extension
python3 scripts/plot_latency.py out.csv --out latency.png
```

Outputs:
- `latency_raw.png`: p50/p99 vs `ts_epoch_ms`. Series are labelled `pub NN` / `colo NN` and colored by
  type (pub = blue, colo = red) so you can directly compare the two endpoints. Zero/count=0 rows are
  excluded.
- `latency_ema.png`: per-connection EMA of p50/p99 vs `ts_epoch_ms`. Tune smoothing with `--ema-alpha`
  (default 0.2).
