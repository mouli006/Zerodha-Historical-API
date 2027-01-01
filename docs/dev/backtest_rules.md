# Backtest rules, part 1 (#297)

One read-only module answers, for every backtest, three questions about a stock-day: may this stock be traded on this
day, how many shares may one order hold at most, and at which price. It reads the existing stores (bhavcopy parquet,
security master, adjustment factors, exit list and exit values, special-sessions calendar, the combined minute day
sources and the latest data audit) and never writes a store file, takes no lock and changes no loader. An unknown
stock raises the security master's `KeyError` (`day_rules`: the loader's `NoMinuteData`); a bad audit input raises `BacktestRulesError` with plain text.
No strategy, no signal, no result and no order code live here: only data-quality rules.

- Code: `backfill/equity/backtest_rules.py` (the command is the same module).
- Tests: `tests/test_backtest_rules_297.py` and `tests/test_coarse_price_301.py` (made-up stores in `tmp_path`, real
  builders; no network, no `.env`).

Constants: `HOLE_MINUTES = 15` (a missing run of this many minutes or more closes the day),
`VOLUME_DAYS = 20` (the median NSE volume is taken over this many traded days before the day),
`MAX_PRICE_STEP = 0.01` (a loaded minute price step above this share of the day's NSE close closes minute trades),
`CONVERTED_FROM = 1.02` (a day whose `|loaded high / stored minute high|` is above this was converted from rounded
prices), `MIN_PRICES = 10` (a month with fewer different stored prices takes the stored step of its whole year).

## 1. `day_rules(key, start, end, folder=None, audit=None, context=None, hole_minutes=HOLE_MINUTES, max_step=MAX_PRICE_STEP)`

One row per **traded** day of `minute_combined.day_sources` (the price guard on) between `start` and `end`:
`date, source, tradable, reasons, source_reason`. `tradable` is True when `reasons` is empty. `reasons` is a
`|`-joined text in this fixed order:

| reason | rule | why / example |
|---|---|---|
| `NO_MINUTES` | the day's source is `NONE`; `source_reason` holds `day_sources`' reason (empty otherwise) | no minute bars to trade: a missing day or a day the price guard left out |
| `SPECIAL_SESSION` | the day is a row of `manual_special_sessions.csv` (Muhurat, budget weekend, special Saturday, outage) | the session times are not the regular day; BPCL on the 2025-10-21 Muhurat day (P262); the 2021-02-24 outage (P291) |
| `MARKET_WIDE` | the audit's `minute_holes.csv` has a `MARKET_WIDE` row on this date for ANY stock | the whole date is suspect (13 Mar 2020, P291); it closes every stock, also a thin stock that has no row of its own |
| `HOLE` | the audit has a row of this stock on this day, not `MARKET_WIDE`, with `longest_gap_min >= hole_minutes` | a real hole inside the stored minutes: BHARATFIN 2015-10-06 first bar 12:30 (P294), DATAPATTNS 2023-05-15 missing 11:46-15:09, 204 minutes (P295) |
| `NO_TRADES` | the audit row's label contains `ALL_ZERO_VOLUME` | bars but no traded bar: there is no fill to price |
| `COARSE_PRICE` | a KITE / ICICI day whose factor abs(loaded high / stored minute_high) is above `CONVERTED_FROM`, with loaded step (stored step of its month × factor) / NSE close above `max_step` (or a step that cannot be measured) | Kite's rounded old prices: INDOTHAI 2017-01-04 (stored step 0.10, factor 9.9, close 19.80) jumps a step from 18.81 to 19.80 (5 %); PRIVISCL 2017-04-25 (factor 5,291, step 0.05); a 2 % stop or target cannot be tested |
| `NOT_AUDITED` | the day is later than the newest Kite day the audit checked | the audit has not looked at the day: never assume it is clean |

**Coarse prices (`COARSE_PRICE`, #301; `max_step`, default `MAX_PRICE_STEP = 0.01`).** Kite divides old prices by
later splits and bonuses and rounds them; the loader multiplies them back, so on some converted days stored prices
move in very large steps (one step of INDOTHAI 2017-01-04 is 5 % of the price). Only days whose source is KITE or
ICICI are checked. **Factor of a day** = `|loaded high / stored minute_high|` from that source's `days.parquet`
(`price_guard.loaded_values`); missing, zero or infinite counts as 1. Only a day with a factor above
`CONVERTED_FROM` (1.02) is a converted day; other days are never closed by this rule (cheap shares have their own
rule later). **Stored step of a month** = the smallest difference above 0.0005 between two different stored prices
(open, high, low, close of all stored bars of that source in that calendar month, prices above 0, rounded to 4
decimals). A month with fewer than `MIN_PRICES` (10) different prices, or without any difference, takes the step of
its whole calendar year. Always the whole month / year is used, never only the asked days: the answer for a day does
not depend on `start` and `end`. **Loaded step** = stored step × the day's factor. The day gets `COARSE_PRICE` when
loaded step / NSE close (the raw close of the bhavcopy row the price guard uses, `minute_combined._bhav_prices`) is
larger than `max_step`; exactly on the limit stays open (allowance 1e-9). A converted day whose step cannot be
measured at all (the whole year holds one price) is closed too. No NSE close: not closed by this rule. Example:
INDOTHAI 2017-01-04 (0.10 × 9.9 / 19.80 = 5 %) closed, `max_step=0.06` opens it; NMDC (converted, 0.5 %) open; a
stock without conversion at ₹3.00 (natural step 1.7 %) open. Only the year files that hold a converted day are read,
each once per call, only the columns `ts, open, high, low, close`; vectorised, no loop over bars. A `days.parquet`
without the needed columns: no day is checked, never an error. `max_step=None` switches the rule off and gives
exactly the old result; a value that is not None and not a number above 0 raises `BacktestRulesError`. **The minutes
stay stored and loadable: only minute trades are closed. NSE's own daily prices are not touched. The whole month is
used to judge the quality of the stored data, it is never a signal.** `summary` and the `day` command use the rule
by default (`RULE_COLUMNS` and the `day` output keep their form). **Limits:** a converted day whose year file is
missing or lacks a needed column has no measurable step and is closed too; DHAN and NONE days are not checked.

The old-era F&O closing part is **not** a hole: a row with `last_bar` 15:14, `longest_gap_from` 15:15 and gap 15 on
2026-08-03 .. 2026-12-04 is only the 15:15-15:29 close (F&O stocks ended at 15:14 then). SYRMA 2026-11-02 stays open;
the same row on 2026-12-07 closes (point 127: F&O stocks ended at 15:14 in that era).
The labels `CLOSING_AUCTION` and `SHORT_DAY` alone never close a day (P257). A gap of 14 stays open, 15 closes.

**Audit (`audit`).** `None` = the newest `analysis/audit_<yyyy-mm-dd>[_b.._h]` holding `minute_holes.csv`,
`run_info.json` and `report.txt`; for one date the plain name is older than `_b`, then `_c` ... `_h`. `audit` may also be
an audit folder or a table returned by `load_audit`. The newest Kite day the audit checked is read from the line
"newest Kite day YYYY-MM-DD" of `report.txt`; without it, or when `run_info.json` says that the hole check did not run
or had errors, or ran out of time before it read every suspect day (`not_read`), or that a
store changed during the audit (`stores_changed`, exit code 2), or when the audit covered clearly fewer stocks than the
security master (`--stocks`), `load_audit` raises `BacktestRulesError` instead of guessing.

**Limits:** `NOT_AUDITED` looks only at the date: an old day that gets its minutes after the audit counts as audited
until the next audit. A stock that trades little (bhavcopy trades below the session's minutes) is not in the audit's hole check
at all; for such a stock only the volume limit protects. `day_rules` uses `day_sources` with the price guard on, so
a price-off day is `NO_MINUTES`. A `MARKET_WIDE` row for any stock closes the date for every stock; this is on
purpose (P291). The closing-part exception matches the three fields named above and the two dates exactly.

## 2. `load_audit(folder=None, audit=None)`

Returns the audit's hole table (`minute_holes.csv`, all `audit_minutes.HOLE_COLUMNS`) as a DataFrame, dates as
`datetime.date`, `longest_gap_min` numeric. `attrs`: `audit` (folder name), `audit_folder` (path),
`last_checked_day` (`datetime.date`). `audit` = an audit folder; `None` = the newest matching folder under
`<folder>/analysis/`. A missing folder or file, a missing column, bad JSON, a hole check
that did not run or a missing last checked day raises
`BacktestRulesError` with plain text (never an empty list).

Example: `load_audit("/data").attrs["audit"] == "audit_2026-12-08_b"` when both `audit_2026-12-08` and
`audit_2026-12-08_b` exist.

**Why:** an empty or half-read audit would open every day.

**Limits:** the required columns are the audit's output schema (`audit_minutes.HOLE_COLUMNS`), not a subset. An empty
but valid `minute_holes.csv` (header only) is a valid audit with zero rows.

## 3. `volume_limit(key, day, share, folder=None)`

The most shares one order may hold: `share` (required, a number with `0 < share <= 1`; 0, 1.1, None are refused with
`ValueError`) times the **smaller** of (a) the median NSE day volume of the 20 traded days before `day` and (b) the
NSE volume of `day` itself, rounded down. Returns `{"shares": int, "median_volume": float, "day_volume": float}` so a
caller can see which volume was the limit. **Volume is the bhavcopy's EQ / BE / BZ volume** (rows with volume > 0),
never minute bars (P41, P67, P85, P170). Shares before a split or bonus are converted to the shares of `day` with the
app's own adjustment factors: `volume(d) * factor(d) / factor(day)`; an event with its ex-date after `day` is never
used. Fewer than 20 earlier traded days gives 0 shares; a day that is not traded gives 0 shares.
**Why:** minute volumes of the sources differ from NSE's. (b) is known only after the close: it limits a fill, it is
never a signal.
Example: 20 earlier days at 1,000 shares, day volume 2,000, `share=0.25` -> `shares=250`.
**Limits:** when a stock has two traded bhavcopy rows on one date (an ISIN change day), their volumes are summed. The
adjustment table must be built (it covers every master security, factor 1 when there is no event).

## 4. `traded_minutes(bars)` and `traded_bars(bars)`

`traded_bars` keeps only bars with `volume > 0`. `traded_minutes(bars)` returns a pandas Series named
`traded_minutes`, indexed by day (`datetime.date`): the number of bars with volume > 0 that day (P293: a 375-bar day
with 226 traded bars gives 226). **Why:** zero-volume bars are fills / padding, not trades. **Limits:** the bars are
the loader's own (`load_minute_best`); this module never loads bars.

## 5. `fill_price(bars, ts, side)`

The price of an order decided at the end of minute `ts` (side `BUY` or `SELL`, required). Only bars with volume > 0,
only after `ts` (never the minute `ts` itself), only the same day. Take the first two of them in time order: BUY takes
the higher close, SELL the lower close (P248). Returns `(price, time of the second bar)`; fewer than two such bars ->
`None` = no fill. **Why (P248):** Kite sometimes books a trade one minute late (BHANDARI 2026-12-02: the minute 09:25
closes at 2.60 in Dhan and at 2.23 in Kite), so a fill never relies on one exact minute. Example with made-up bars, as in
the test: the next two traded closes are 2.60 and 2.23, so BUY is 2.60 and SELL is 2.23 (a zero-volume bar or a bar in
the same minute never fills or counts). A `ts` without a time zone is IST, like the bars of
`load_minute_best`. **Limits:** no slippage, costs or size are applied here; a fill at the last minute of the day gives `None`.

## 6. `known_since(key, folder=None)`

Returns `{"security_id", "symbol", "first_date", "note"}`: the stock's first NSE date (its first bhavcopy appearance
in the security master) and the note `"first NSE date, not the age of the company"` (P92, BONDADA). No function calls
a stock "new": a company can be old and listed on NSE only recently. **Limits:** it is the first NSE bhavcopy date of
the master's security, not an incorporation date and not the first Kite / ICICI day.

## 7. `held_value(key, day, folder=None)`

The value of one held share on `day`: the raw NSE close of `day` when there is one (`source="DAY"`); else the last
NSE close before it (`"LAST_KNOWN"`, converted to the shares of `day` when a split or bonus lies between); after the last day of a stock in the exit list, `exit_values.exit_value`
decides (`"EXIT"`, its `price`, also 0.0 for ZERO). Returns `{"security_id", "date", "price", "source", "as_of",
"value"}` (`as_of` = the date whose close / exit value was used). A position is therefore valued also on a closed day
(weekend, holiday, suspension). **Why:** a position does not disappear on a closed day or when a stock leaves NSE (P207). Example:
ELPROINTL's last NSE day is 2026-11-17. It is not in the exit list until about mid-February 2027, so until then the
answer is `LAST_KNOWN`, after that `EXIT` (the test uses a made-up ZERO row). **Limits:** the exit list must be built (`exits.py`); a non-STOCK exit
gives `price=None`; when several bhavcopy rows exist on a day the highest-volume row's close is used; a day before the
stock's first NSE date with no earlier close gives `price=None`, `source="NONE"`.

## A symbol that two security_ids used

KAUSHALYA and VERTOZ are examples: the security master holds an older and a later security_id under one symbol (review
flag `symbol_reused?`). They may be the same company after a relisting or a capital reduction, not yet linked by hand
(#2, P172). The rules never join them and never guess: `volume_limit` and `held_value` take the security that had the
symbol on `day`, `day_rules` the one that had it on `start` (and returns only its days). When no day is given or nobody
had the symbol then, they raise `BacktestRulesError`; `known_since` always asks for the security_id of such a symbol.
**Why:** a guess would value a held share with the price of another security, possibly on another share scale. An engine
should use security_ids. **Limits:** a share held over such a relisting is valued by the older security_id's exit value;
the later prices are not used for it until the two are linked.

## 8. Command (read only)

```
python -m backfill.equity.backtest_rules day SYMBOL YYYY-MM-DD [--folder F] [--audit DIR]
python -m backfill.equity.backtest_rules summary --out DIR [--folder F] [--audit DIR]
```

- `day` prints one row (`date=... source=... tradable=... reasons=... source_reason=...`) or `No traded day ...`.
- `summary` runs `day_rules` for every STOCK security of the security master and writes a **new** folder `DIR`:
  - `summary.csv`: `reason, stock-days, stocks` (one row per reason token of the closed days; a day with two reasons
    counts for each reason);
  - `closed_days.csv`: `security_id, symbol, date, source, reasons` (every non-tradable stock-day).
- `DIR` must not exist yet. Like `minute_combined report`, `summary` refuses (exit 2, nothing written) when `DIR`
  exists, when a writer lock is held (`minute_combined.busy`: Kite / ICICI / Dhan store, equity update, bhavcopy
  store, re-checked at the end together with the lock files' times, so a writer that came and went is seen too), or when `minute_plan.check_inputs` fails. `--folder` and `--audit` must be absolute.
- Exit codes: 0 done, 2 refused or error (`Not run: ...`). It never takes a lock.

**Limits (known):**
- `summary` calls `day_sources` per stock, which reads the bhavcopy year files per security; the combined report's
  bulk `traded_by_stock` is faster for many stocks, but the rule here stays exactly `day_sources` (guard on).
- The audit's hole check skips thin stocks; only the volume limit protects them. DHAN days are not covered by the
  audit's price / hole checks (see `docs/dev/equity_minute_combined.md`).
