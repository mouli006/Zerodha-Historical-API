# Dhan equity 1-minute data (#260 part 1)

Dhan is a third source of NSE equity 1-minute candles, downloaded **every day for every live stock, next to Kite**
(D257). After about a month of daily Dhan-vs-Kite reports, the project decides whether to keep Kite for equity.
Part 1 (this page) is the client, the store, the daily `update` and the read-only `compare`. Part 2 (built, #260
part 2) plugs Dhan into the combined loader (`minute_combined.py`) and the audit (`audit.py`); the price and hole
checks for Dhan days and any backfill of older days remain open.

Modules: `backfill/equity/dhan_client.py`, `dhan_scrip.py`, `dhan_store.py`, `dhan_update.py`; CLI `dhan_equity.py`.
Equity code never imports the F&O client `backfill/dhan_api.py` (`tests/test_equity_imports.py`). The few lines
needed (endpoint, token rule, candle arrays, error map) are copied into `dhan_client.py`.

## What the sample proved (3 Dec 2026, 13 calls, all HTTP 200)

`D:\Data\NSE_equity\analysis\dhan_sample_2026-12-03\`:

**The request that works**
- `POST https://api.dhan.co/v2/charts/intraday`.
- Body: `securityId`, `exchangeSegment "NSE_EQ"`, `instrument "EQUITY"`, `interval "1"`, `oi false`,
  `fromDate "<d> 09:00:00"`, `toDate "<d> 16:00:00"`.
- The answer is parallel arrays. `timestamp` is epoch seconds, the bar's start in IST.

**Matching our stocks to Dhan ids**
- The detailed scrip master (`api-scrip-master-detailed.csv`) has `ISIN`, `SECURITY_ID` and `SERIES`.
- NSE equity rows are `EXCH_ID NSE` and `SEGMENT E`. Stocks are matched by ISIN.
- COMPINFO, EDUCOMP and SKIL are not in Dhan at all.

**Fresh days (fetched the same evening)**
- Prices are raw: high and low equal the bhavcopy, and Dhan equals Kite bar by bar.
- F&O stocks have 360 bars, 09:15-15:14 (the closing auction starts at 15:15), up to 2026-12-04. From 2026-12-07
  they have 375 bars to 15:29 (auction 15:30-15:40, no bars). Other stocks have 375 bars.

**Older days**
- Splits and bonuses are adjusted.
- Dividends are not cut.

## Commands

```
python dhan_equity.py update [--target YYYY-MM-DD] [--dry-run] [--speed 4] [--refetch] [--folder ABS] [--root ABS] [--env-dir ABS]
python dhan_equity.py compare --date YYYY-MM-DD [--out ABS] [--folder ABS] [--root ABS] [--env-dir ABS]
```

### update

**Which day and which stocks**
- The target day is the newest bhavcopy day.
- `--target` must be a day with EQ / BE / BZ bhavcopy rows, else the run refuses with exit 2. This is the P229
  lesson: a holiday is never a target.
- The universe is every security of kind STOCK with an EQ / BE / BZ row that day, found through the security
  master's `isin_owner`. ETFs and rights entitlements are left out and counted.

**The Dhan ids**
- Dhan's detailed scrip master (no token needed) is downloaded once per run.
- It is saved unchanged as `reference\api-scrip-master-detailed_<IST date>.csv`. A file of the same day is reused,
  never overwritten. If the download fails, the newest saved file is used.
- Each stock is matched by **the ISIN on the target day's bhavcopy row**:
  - one Dhan id → `ISIN`;
  - several ids → the one whose `SERIES` equals the bhavcopy series;
  - still several → `AMBIGUOUS` (not called, listed);
  - none → `NOT_IN_DHAN`. This is never an error: a days row is written with `minute_rows` 0, the bhavcopy row and
    the check `NOT_IN_DHAN`.
- The result is written to `reference\dhan_ids_<target>.csv` (`_b` on a second run of the same target).

**The calls**
- One call per matched stock, 09:00-16:00 (`day_window(day)`). On a special-session day of
  `manual_special_sessions.csv` with times it is `min(09:00, start)` to `max(16:00, end + 30 minutes)` at most 23:59;
  a special target day without times raises `DhanUpdateError` before any Dhan call and writes nothing. An unreadable
  list means ordinary hours and one log line.
- The calls are paced by `backfill.fetch.RateLimiter` (default 4 requests a second, at most 5; Dhan allows 5) and
  retried by `fetch_chunk` (10 tries, waits of 2 to 60 s).
- Each stock-day is written as it comes.
- A stock-day already stored is skipped. `--refetch` replaces it, but first copies its old bars and row to
  `archive\refetch_<time>\`. Nothing is ever deleted.
- A run stopped and started again fetches only the missing days.

**Locks: refused with exit 4** while any of these is held (every probed path is printed):
- its own `.lock`;
- `equity_1min\.lock` (Kite `update` / fixes);
- `equity_update.lock`;
- `NSE_CM_bhav\.lock`;
- `security_master\.lock`;
- any Dhan F&O `<FNO_RAW_DHAN>[\with_zero_volume|\without_zero_volume]\*_FnO_1min\.lock`. The F&O download
  shares Dhan's Data API limit of 5 requests a second and 100,000 a day (D256).

**The end lines** give:
- the universe, the stocks left out, matched, NOT_IN_DHAN, AMBIGUOUS and already stored;
- fetched, empty (0 bars) and failed;
- calls, 429s and seconds;
- the label counts.

**`--dry-run`**
- Makes no Dhan call and writes nothing.
- It uses the scrip master saved today, else downloads it into memory only.
- It prints the universe, the matches and the number of calls a real run would make.

**`--env-dir`**
- Reads the settings (Dhan token, `FNO_RAW_DHAN`, the data folder) from the secrets file in another folder.
- It is needed when running from a git worktree, which has no secrets file (L27.65).
- The token is never printed, logged or put in a message.

### compare (read only, flag only)

**What it compares**
- For every stock with a days row on the date in the Dhan store or the Kite store, it compares the session bars
  (09:15-15:29; on a special-session day with times, `start` to `end` exclusive without the break; a special day
  without times is refused with `DhanUpdateError`):
  - all bars: in both, only Dhan, only Kite (`dhan_bars`, `kite_bars`, `both_bars`, `only_dhan`, `only_kite`);
  - traded bars (volume > 0 in that source): `dhan_traded`, `kite_traded`, `both_traded`, `only_dhan_traded`,
    `only_kite_traded`, and `fill_bars` (Dhan's zero-volume fill bars, a count, no flag); see "Zero-volume fill bars";
  - Δ close per minute (max, median %) on the minutes **traded in both** only, Δ last close %, Δ high / low %,
    Δ volume %;
  - each source against the bhavcopy HIGH / LOW / LAST / volume.
- Kite is read with `minute_store.load_minute(prices="raw")`. Neither store is ever written.

**Flags (flag only)**
- `LAST_CLOSE`: |Δ last close| > 0.5 %.
- `HIGH_LOW`: |Δ high| or |Δ low| > 2 %.
- `VOLUME`: |Δ volume| > 5 %.
- `BARS`: the traded bar counts differ by more than 5.
- `ONE_SOURCE`: minutes in only one store.

**Output**
- A new folder (default `<folder>\analysis\dhan_vs_kite_<date>\`), never overwritten: `_b`, `_c` ….
- It holds `days.csv`, `flags.csv` and `summary.md` (the counts of both views and the 20 worst rows by the
  traded-in-both Δ close).
- compare refuses (exit 4) while the Dhan or Kite store's lock is held.
- Console lines never crash on a character (P246): `dhan_equity.py` sets its console to `errors="replace"`, so the
  cp1252 console shows `?` for "Δ"; the files stay UTF-8.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Done. |
| 1 | Some stock-days failed. Run the same command again: stored days are skipped. |
| 2 | Bad arguments, not built, no bhavcopy for the target, or `--folder` / `--root` / `--out` inside the repo. |
| 3 | Dhan refused the token or the plan (401, DH-901, DH-902, 806, 807), or no valid token. Stored days are kept. |
| 4 | A lock is held or a writer is running. |

## Store `<folder>\equity_1min_dhan\` (or `--root`)

| Path | What |
|---|---|
| `data\<sid>\<year>.parquet` | minutes as received: `ts` (Asia/Kolkata, bar start), open / high / low / close float64, volume int64 |
| `data\<sid>\days.parquet` | one row per day (`dhan_store.DAY_COLUMNS`) |
| `reference\` | the scrip master of each day, `dhan_ids_<target>.csv` |
| `archive\refetch_<time>\` | old bars and row of days replaced by `--refetch` |
| `download_progress.sqlite` | `runs` (running / DONE / STOPPED / ABORTED) and `days` (one row per stock-day attempt) |
| `.lock` | one writer at a time (`backfill.locks.RunLock`) |

**The days row** holds:
- `dhan_id`, `minute_rows`, `session_rows`, `traded_rows` (session bars with volume > 0), `fill_rows` (session
  zero-volume fill bars), `bars_outside`, `first_bar`, `last_bar` (rows stored before fix round 1 have no
  `traded_rows` / `fill_rows`); `dhan_store.day_row(..., hours=None)` uses 09:15-15:29 by default and on a special day
  with times the session `start` to `end` (end exclusive) without the break for `session_*`, `bars_outside` and the
  labels (`compare` uses the same hours); the columns do not change;
- the session open / high / low / close / volume (after `minute_store.clean_bars`);
- the bhavcopy open / high / low / close / last / volume;
- `high_off_pct`, `low_off_pct`, `last_off_pct` (against LAST), `volume_off_pct`;
- `check`, `fetched_at`, `run_id`.

**Writing order:** the bars are written before the row. Bars of a day left without a row (a run killed between the
two writes) are replaced at the next run.

`dhan_store.load_minute_dhan(sid, start, end, root, clean=True, prices="raw", folder=None)` returns the stored bars,
source `DHAN`. `prices="raw"` is as stored; `"ours"` divides prices by our factor and multiplies volume by it (like
`icici_store.load_minute_icici`); with `folder` and no `root`, the root is `dhan_store.out_dir(folder)`.

### Labels (flags only; `OK` when none)

| Label | When |
|---|---|
| `NOT_IN_DHAN` | no Dhan id for the stock's ISIN |
| `EXTRA_SESSION` | bars outside the session (09:15-15:29; a special day's `hours`) (2021 days hold 09:07-09:14 and 15:30-15:59 bars) |
| `MINUTE_EMPTY` | bhavcopy volume > 0 and no session bar |
| `HIGHLOW_DIFF` | session high or low off the bhavcopy HIGH / LOW by more than 0.05 % + ₹0.025 (Kite's `PRICE_REL` / `HALF_TICK`) |
| `CLOSE_DIFF` | last session close off the bhavcopy LAST by more than the same tolerance |
| `CLOSING_AUCTION` | the same, but up to 2026-12-04 the last session bar is in 15:00-15:28 (F&O stocks end 15:14); from 2026-12-07 the stock is in that day's F&O list (STF rows of the stored NSE F&O bhavcopy; no list: `CLOSE_DIFF`, a warning line and `F&O list missing: N days` in the end block). See docs/dev/equity_minute_download.md "Second era" |
| `VOLUME_DIFF` | session volume above bhavcopy × 1.01 + 1 or below bhavcopy × 0.5 (Kite's limits) |

Fill bars are no label: they show as `fill_rows` in `days.parquet` and `fill_bars` in `compare` (a label would mark
about 2,154 of 2,629 stocks every day and hide the real labels).

### Zero-volume fill bars (P247)

- **What Dhan sends:** for every session minute without a trade, Dhan sends a bar with volume 0 and
  open = high = low = close = the last traded price. In the real run of Wed 2 Dec 2026: BHANDARI had 244 such bars of
  375, JISLDVREQS 331 of 374, RELIANCE 0 of 360.
- **The store keeps them** exactly as received (nothing dropped); `days.parquet` counts them in `fill_rows` (no
  label). The session OHLC / volume are unchanged (a fill bar adds no volume and no new high or low).
- **Why compare uses traded bars:** Kite also stores zero-volume bars, but not for the same minutes (BHANDARI 2 Dec:
  Dhan 375 bars, Kite 298, both 131 traded; P185), so all-bars counts differ by source and made the `BARS` flag fire
  on 1,497 of 2,629 stocks. `compare` counts traded bars for `BARS` and takes Δ close only on minutes traded in both;
  the all-bars counts are still shown.

### P248 (open): minutes traded in only one source

- On 2 Dec, minutes traded in only one source were on most stocks (only Dhan 1,957, only Kite 1,736 of 2,629), and
  BHANDARI kept a 16.59 % Δ close on a minute traded in both (09:25).
- Main cause found (read-only probe, `H\cc_out\20261204-1603-p248.md`): Kite books part of a minute's trades in the
  next minute. 2,387 only-Dhan minutes have an only-Kite minute one later with the same volume, 40 one earlier.
  BHANDARI 09:25: 2,603 shares at 2.60 are in Dhan's 09:25 but in Kite's 09:26.
- Still open: Dhan's 09:15 holds more volume than Kite's on 1,102 stocks (the pre-open trade?), and day volumes
  without 09:15 differ on 1,737 stocks. So `BARS` and Δ close per minute will keep showing this lag.
- **Part 2:** the loader that plugs Dhan into the combined data treats a fill bar as "no trade", like Kite's
  zero-volume bars (P185): it stays in the result with volume 0.

## Running it (rule 32)

**Never together with:**
- the Dhan F&O download (the shared Data API limit);
- the Kite `update`;
- `equity_update.py`.

`update` refuses while their locks are held. Run it in the evening after `equity_update.py` has stored the day's
bhavcopy and master. About 2,650 calls take ~11 minutes at 4 requests a second.

## Part 2 (built, #260 part 2)

- **Combined loader** (`minute_combined.py`): order Kite → ICICI → Dhan, one source per stock-day (D256). A Dhan day
  is used only when Kite has no minutes, ICICI does not serve it and the Dhan row is usable: not `NOT_IN_DHAN`, has
  minutes and session volume, all six session / bhavcopy prices present and > 0, close within 5 % of `bhav_last` and
  high / low within 20 % of `bhav_high` / `bhav_low` (never the SBCL 2026-12-23 bonus-adjusted day: 388.35 against
  1,165.10). `decide(..., dhan=None)` returns `dhan_label`, `dhan_bars`, `dhan_volume`; NONE reasons get a third
  part `<kite>+<icici>+<dhan>` when Dhan has a row that day. `load_minute_dhan` gained `prices` (`"raw"` / `"ours"`)
  and `folder`; `load_minute_best` loads DHAN days the same way; a Dhan zero-volume bar stays with volume 0. The
  report adds a `dhan` count, `dhan_days.csv` and the Dhan store lock. See docs/dev/equity_minute_combined.md.
- **Audit** (`audit.py`): DHAN days are counted in the flags and listed in `dhan_days.csv` with the line "Dhan days
  loaded (no Kite, no ICICI minutes): N in M stocks (dhan_days.csv); not covered by the price and hole checks". A DHAN
  day newer than the newest Kite day is `UPDATE_PENDING` (evidence `DHAN until the Kite update; <reason>`), a not
  yet finished day `NOT_FINISHED`; any other DHAN day is no gap. `classify_equity` accepts the three-part reason and
  decides on the Kite and ICICI parts only, keeping the Dhan part at the end of the evidence. `audit_prices.py` and
  `audit_minutes.py` are unchanged and still check only KITE / ICICI days. See docs/dev/data_audit.md.
- Tests: `tests/test_dhan_loader_260.py`.

**Still open:**
- The #251 price check and the #252 hole check for Dhan days (they look only at KITE / ICICI days today).
- Backfill of older days (Dhan keeps about 5 years).
- A price guard for Kite or ICICI days (#282).
