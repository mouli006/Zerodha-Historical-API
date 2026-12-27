# Combined Kite + ICICI + Dhan 1-minute loader (#31, P74, #260 part 2, #282)

One loader over the three minute stores: the Kite store `equity_1min/`, the ICICI store `equity_1min_icici/` and the
Dhan store `equity_1min_dhan/`. Each stock-day comes from **exactly one source**, never mixed, in the order
Kite -> ICICI -> Dhan.
- Code: `backfill/equity/minute_combined.py`, which is read only: it writes no store file and takes no lock.
- Tests: `tests/test_minute_combined.py`, `tests/test_dhan_loader_260.py`, `tests/test_price_guard_282.py`.
- Discovery: 2 Nov, on main `3a7519b`. The build: 3 Nov. Dhan added by #260 part 2; the price guard by #282.

## Rule (decisions D-a .. D-g, approved 2 Nov)
"Has minutes" means the source's `days.parquet` row has `minute_rows > 0`. In both stores this agrees 100% with the
labels: no MINUTE_EMPTY, ICICI_EMPTY or ICICI_BEFORE_START row has bars.

| | case | source | reason / flags |
|---|---|---|---|
| D-a | Kite has minutes on a traded day, whatever its label (DAY_EMPTY, SHORT_DAY, HIGHLOW_DIFF, a stale EXTRA_SESSION ...) — the price guard (#282) can still leave the day out | KITE | reason `KITE`; the labels without OK in `day_flags` |
| D-a | Kite has minutes, but no conversion is stored (`minute_scale`, and `ratio`, or for ADDITIVE `kite_multiplier` + `kite_difference`; 0 rows on 2 Nov) | NONE | `KITE_NO_CONVERSION` |
| D-b | Kite has no minutes (MINUTE_EMPTY, no row, no folder) and ICICI has minutes | ICICI | why not Kite: `KITE_MINUTE_EMPTY` / `NO_KITE_ROW` / `NO_KITE_FOLDER` / `KITE_NO_MINUTES`; ICICI's labels (DAY_EMPTY, SHORT_DAY, HIGHLOW_DIFF, CLOSE_DIFF, SCALE_UNSURE ...) in `day_flags` |
| D-h | Kite has no minutes, ICICI does not serve it (no minutes, mixed series ...) and Dhan has a usable row on a traded day | DHAN | why neither served it: `<kite part>+<icici part>`; Dhan's labels without OK in `day_flags` |
| D-i | Dhan has a row, but not usable (first match): `NOT_IN_DHAN`; `DHAN_NO_MINUTES` (minute_rows 0, session_rows 0 or session_volume missing / 0); `DHAN_NOT_CHECKED` (a session or bhavcopy price missing or <= 0); `DHAN_PRICE_OFF` (close > 5 % off `bhav_last`, or high / low > 20 % off `bhav_high` / `bhav_low`; ratios from the prices, not the stored `*_off_pct`) | NONE | `<kite part>+<icici part>+<dhan part>` (`CLOSE_OFF = 0.05`, `HL_OFF = 0.20`: the limits of `audit_prices.py`, not imported) |
| D-j | a Dhan row on a day without a bhavcopy trade | - | ignored: it adds no row to the day table |
| D-c | Kite has a short day and ICICI a full day | KITE | `SHORT_DAY` flag; ICICI for short days is #32 |
| E6 | both sources have minutes (0 days on 2 Nov: ICICI's plan skips every Kite day) | KITE | |
| D-d | minutes but no bhavcopy trade that day | the source that would be used | `traded=False`, reason `NO_BHAV_ROW`; not loaded unless `include_no_trade=True` |
| D-e | bars outside 09:15-15:29 | | dropped on normal days; on a day of `manual_special_sessions.csv` (any kind) kept, also before `start`, except bars at or after the calendar row's `end` when it has one (17:00 keeps 16:59, drops 17:00 and after), and with `guard=True` and `regular_hours=True` bars inside the row's optional break (`break_start <= minute < break_end`) are dropped too; `regular_hours=False` keeps every bar |
| D-f | neither source has minutes | NONE | `<kite part>+<icici part>`, plus `+<dhan part>` when Dhan has a row that day (a NONE day without a Dhan row keeps the two parts) |
| D-g | frozen stock: the active Kite token review row (`equity_1min/tokencheck/token_review.csv`) is PENDING or REJECTED | as stored | `frozen=True` on every day (ACCEPTED is not frozen; a missing file means no frozen stock) |

**Trading day:** a bhavcopy row of one of the stock's ISINs, series EQ / BE / BZ, with volume > 0 (the vendor-list
definition), read through `security_master.history` (one stock) or the year files (the report). This rule replaces
the stale Kite EXTRA_SESSION labels: 18,108 EXTRA_SESSION rows with minutes are traded days, such as weekend sessions
whose bhavcopy came later.

**NONE reasons:**
- **Kite part:**
  - `NO_KITE_FOLDER`;
  - `NO_KITE_ROW`;
  - `KITE_MINUTE_EMPTY`;
  - `KITE_NO_MINUTES`: a row with 0 bars and no MINUTE_EMPTY, such as an old EXTRA_SESSION row.
- **ICICI part, from the ICICI row:**
  - `ICICI_EMPTY`;
  - `ICICI_BEFORE_START`;
  - `ICICI_NO_MINUTES`: another label without bars.
  - `ICICI_MIXED_SERIES` (P162, 5 Nov): ICICI has minutes, but the day holds two series (label `MIXED_SERIES`, or its
    stored bars checked by `icici_guard.dup_days`, so the day is refused before the label is written). Never loaded.
- **The net in `load_minute_best`:** a loaded day that still holds a timestamp twice is dropped and becomes NONE
  (`ICICI_MIXED_SERIES` for an ICICI day, `DUPLICATE_TIMESTAMPS` otherwise). The loader never returns a timestamp
  twice. Revised ICICI copies (`DUPLICATE_MINUTE`) load the last copy (`load_minute_icici`).
- **ICICI part without an ICICI row, from the plan (`icici_plan.read_plan`, read only):**
  - `NOT_IN_ICICI` (the plan's match kind);
  - `ICICI_REVIEW` (match REVIEW);
  - `ICICI_NOT_YET_FETCHED` (a planned day with no row yet);
  - `NOT_IN_ICICI_PLAN` (a day the plan never asks for: market-wide rows above the plan's priority, or not in
    `kite_gaps.csv`; also every day when no plan is built).
- **Dhan part (only when the stock has a Dhan `days.parquet` row that day; first match wins):**
  - `NOT_IN_DHAN`: the Dhan `check` holds `NOT_IN_DHAN`;
  - `DHAN_NO_MINUTES`: `minute_rows` 0, or `session_rows` 0, or `session_volume` missing or 0;
  - `DHAN_NOT_CHECKED`: `session_close`, `session_high`, `session_low`, `bhav_last`, `bhav_high` or `bhav_low`
    missing or <= 0;
  - `DHAN_PRICE_OFF`: close more than 5 % off `bhav_last`, or high / low more than 20 % off `bhav_high` / `bhav_low`
    (the SBCL 2026-12-23 case: Dhan at 388.35 after a bonus, NSE at 1,165.10, volume x 3);
  - otherwise the row is usable and the day is DHAN (unless Kite has minutes or ICICI serves it; a
    `KITE_NO_CONVERSION` day stays NONE).

## Price guard (#282)
`backfill/equity/price_guard.py` holds the audit's price rule in one place (`CLOSE_OFF = 0.05`, `HL_OFF = 0.20`,
`loaded_values`, `price_lists`); `audit_prices.py` imports it, so the audit's lists, reasons, texts and columns do
not change. The guard uses the same rule, numbers and formulas for a **traded** day whose source is KITE or ICICI:
- loaded close / high / low = the day's `minute_close / high / low` of that source's `days.parquet` row, converted as
  `audit_prices.loaded_values` does (Kite `minute_store.convert`, ICICI × `icici_scale`);
- `bhav_close / bhav_high / bhav_low` from the same row; `bhav_last` = the bhavcopy's `last` of the day's EQ / BE / BZ
  row with volume > 0 and the highest volume, taken from the `sm.history` rows `day_sources` already read (no second
  year-file read; the same pick as `audit_prices.read_last`);
- `close_off = min(|close / bhav_close - 1|, |close / bhav_last - 1|)`;
  `hl_off = max(|high / bhav_high - 1|, |low / bhav_low - 1|)`; a bhavcopy price of 0 counts as missing (P324);
- `close_off > 0.05` -> skipped, list CLOSE, reason `PRICE_OFF_CLOSE`; else `hl_off > 0.20` -> skipped, list HIGHLOW,
  reason `PRICE_OFF_HIGHLOW`; else the day is good. A missing price (NaN) never makes a day bad by itself. A
  `days.parquet` without the needed columns is not checked (never an error). NO_BHAV_ROW days (`include_no_trade=True`)
  and DHAN days are not checked (Dhan has its own check, `DHAN_PRICE_OFF`).
- **Two passes.** The rule above on the stored day values (= the audit's list; a missing stored `bhav_high` / `bhav_low`
  is taken from the bhavcopy row, P323) only gives the **suspect** days. Each of
  them is judged again on the bars `load_minute_best` really gives (zero-price and minus-volume bars dropped, regular
  hours, a special session's `end` and its break), with a missing stored bhavcopy price taken from the bhavcopy row. Only a day that is
  off there too is skipped. The stored values also count bars the loader drops: GILLANDERS 2018-12-14 (1 zero-price bar
  in 109, stored low 0) and DHANI 2023-08-16 (a 420.0 bar outside the session) are good days. On 27 Dec 2026 the audit
  listed 2,009 days: 93 of them have a zero-price bar and 23 more are good on their loaded bars. The `loaded_*` values in
  `attrs["guard"]` are those of the loaded bars. A suspect day without any loaded bar is not skipped.
  The bars judged are the default ones, also when the caller asks for `clean=False` or `regular_hours=False`.
- A skipped day gets `source` NONE, `reason` `PRICE_OFF_CLOSE` / `PRICE_OFF_HIGHLOW`, `day_flags` `""`; every other
  column stays. No fallback to another source: the day is left out. `DAY_COLUMNS` does not change.
- `day_sources(..., guard=True)` and `load_minute_best(..., guard=True)` (new keyword, last): `guard=False` is the
  rule without the guard. `attrs["guard"]` of both results: the skipped days, columns `date, source, list,
  loaded_close, loaded_high, loaded_low, bhav_close, bhav_last, bhav_high, bhav_low, close_off_pct, hl_off_pct`
  (`source` = the source it would have had; percentages rounded to 2 as in the audit); empty when nothing is skipped or
  `guard=False`. In `day_sources` it is a list of dicts (so `pd.concat` of two day tables works), in `load_minute_best`
  a DataFrame.
- When every day is left out, `NoMinuteData` is raised as today and its text says how many days the price guard left
  out.
- **Not guarded on purpose:** `decide`, `stock_sources` and `report` stay without the guard. The audit and the report
  use them, so a price-off day stays a loaded day there (counted by its source) and becomes no audit gap; the audit's
  `price_days.csv` still lists it (#251).

**Two bar rules (only with `guard=True` in `load_minute_best`):**
1. **Negative ICICI volume:** `icici_store.load_minute_icici(..., drop_negative_volume=False)` (new keyword, last):
   True drops a bar with a negative volume before `clean_bars` and counts it in `attrs["negative_volume_dropped"]`
   (0 when none); `load_minute_best` passes True with the guard and sums the count into its own
   `attrs["negative_volume_dropped"]` (0 when none). The default keeps today's behaviour (`clean_bars` sets the volume
   to 0 and keeps the bar). Kite and Dhan bars are unchanged.
2. **Special-session end and break:** on a day of `manual_special_sessions.csv` whose row has an `end` time, bars at or after
   `end` are dropped (exclusive: 17:00 keeps 16:59 and drops 17:00); bars inside a break (`break_start <= minute <
   break_end`) are dropped too, also in `_day_prices`. Bars before `start` stay.
   A calendar day without `end` / break is as today. Only with `regular_hours=True` (`regular_hours=False` keeps every bar),
   and the break only with `guard=True`.
   `minute_combined.Context` keeps `special` ({date: kind}) and adds `special_end` ({date: minutes}) and
   `special_break` ({date: (break_start minute, break_end minute)}); a hand-made context without the new field still
   works (no break cut).

## Joining several stocks (P320)
`pd.concat([load_minute_best(a), load_minute_best(b)])` works; the joined table has no `attrs`, so read each stock's
`attrs` first. `attrs["days"]` and `attrs["guard"]` are `AttrsTable`s: normal DataFrames, but `==` / `!=` on the whole
table, with anything, is one True / False (use `.eq()`, `.ne()` or `.equals()` to compare values).

## API
- **`day_sources(key, start=None, end=None, folder=None, context=None, guard=True)`** returns one row per day
  (traded, or not traded with minutes) with these columns:
  - `date, traded, source, reason, day_flags`;
  - `kite_label, icici_label, kite_bars, icici_bars, kite_volume, icici_volume` (the volumes are the rows'
    `minute_volume`);
  - `session_kind` (`""` on a normal day) and `frozen`;
  - `dhan_label, dhan_bars, dhan_volume` (Dhan's `check`, `minute_rows`, `session_volume`; `""`, 0, NaN without a
    Dhan row).

  The key is a security_id or any symbol / ISIN the stock ever had (`minute_store.resolve`). `attrs["security_id"]`
  holds the id; `attrs["guard"]` holds the skipped days (see Price guard; empty when none or `guard=False`).
- **`load_minute_best(key, start=None, end=None, prices="raw"|"ours", clean=True, regular_hours=True,
  include_no_trade=False, folder=None, context=None, guard=True)`** returns the columns `ts, open, high, low, close,
  volume, security_id, symbol, source, day_flags`, in `ts` order.
  - It calls `minute_store.load_minute` for the KITE days, `icici_store.load_minute_icici` for the ICICI days (with
    `drop_negative_volume=True` when `guard=True`) and `dhan_store.load_minute_dhan` for the DHAN days (one call each
    over the range, `prices`, `clean` and `folder` passed on), then keeps each source's own days. With `guard=True`
    the price guard's skipped days (source NONE in the day table) are left out and the ICICI bars with a negative
    volume are dropped; the special-session `end` cuts later bars and its break is dropped when `regular_hours=True`.
  - The conversion, `prices` and `clean` are the existing loaders'; nothing is re-implemented. A Dhan zero-volume bar
    (a fill bar, a minute without a trade) stays with volume 0, as Kite's zero-volume bars do today.
  - `attrs["days"]` holds the day table, `attrs["clean"]` the clean counts per source (`DHAN` only when DHAN days
    were loaded), `attrs["guard"]` the skipped days (empty when none or `guard=False`) and
    `attrs["negative_volume_dropped"]` the dropped negative-volume ICICI bars (0 when none).
  - It raises `NoMinuteData` when no day has bars (the text gives the count the price guard left out, if any).
- **`decide(traded, kite, icici, ctx=None, dhan=None)`** is the rule as a pure function on plain frames (the tests
  use it); without the price guard. `dhan` is Dhan's day rows (or None). `traded_days(rows)` is the trading-day rule.
- **What is read:** only the `days.parquet` columns `date, minute_rows, check, minute_volume` and Kite's conversion
  columns; `date, minute_rows, check, session_rows, session_volume, session_close, session_high, session_low,
  bhav_last, bhav_high, bhav_low` of Dhan; and `ts, close` of the ICICI bars of the days ICICI would serve
  (`icici_mixed_days`). With `guard=True` (day_sources) also `kind, ratio, kite_multiplier, kite_difference,
  minute_scale, minute_open, minute_high, minute_low, minute_close, bhav_close, bhav_high, bhav_low` of the Kite
  days.parquet and `icici_scale, minute_open, minute_high, minute_low, minute_close, bhav_close, bhav_high, bhav_low`
  of the ICICI days.parquet (a file without them is not checked), and the year files of the suspect days. A missing Dhan folder or file gives `dhan=None`
  (never an error, no folder is created). The stored `our_factor` and `*_off_pct` are never read.
- **Examples:**
  - `day_sources("TIL", "2018-11-07", "2018-11-07")`: KITE, flag DAY_EMPTY;
  - `load_minute_best("RELIANCE", "2016-01-01", "2016-01-01")`: ICICI (Kite MINUTE_EMPTY).
- **`dhan_store.load_minute_dhan(sid, start=None, end=None, root=None, clean=True, prices="raw", folder=None)`**:
  `prices="ours"` divides the prices by our factor and multiplies the volume by it (like `load_minute_icici`); with
  `folder` and no `root`, the root is `dhan_store.out_dir(folder)`.

**Do not load while a store is written.** `equity_minute.py update` / `download`, any fix-* / repair / retoken /
token-review `--apply`, `icici_minute.py download` / `checks` and `dhan_equity.py update` write a stock's year files
first and its `days.parquet` last, not as one transaction. A reader in between can pair new bars with old day rows.
The loaders take no lock and check none, the same as the existing loaders.

## Report
`python -m backfill.equity.minute_combined report [--folder F] [--out DIR] [--stocks SID_OR_SYMBOL,...]`
- **Refuses (exit 2):**
  - the output folder exists (default `<folder>/analysis/combined_<IST date>/`, always a new folder);
  - `held()` on `equity_1min/.lock`, `equity_1min_icici/.lock`, `equity_1min_dhan/.lock`, `equity_update.lock` or the
    bhavcopy store lock (a missing Dhan folder is never created and refuses nothing);
  - `minute_plan.check_inputs` fails (an input build running, not built or stale).
- **Never takes a lock,** so it never blocks the 01:00 update. If a lock is held at the end, or a lock file's mtime
  changed during the run, `summary.csv` starts with `# stores changed during the run: re-run` and the exit code is 1.
- **How it reads:** every STOCK security (or `--stocks`), one at a time, `days.parquet`, plus `ts, close` of the
  ICICI year files holding days Kite has no minutes for (the mixed-series check). The bhavcopy year files are read
  once (date, isin, series, volume).
- **Files** (each atomic, only in the new folder):

  | file | content |
  |---|---|
  | `summary.csv` | year x source x reason: stocks, days (traded days) |
  | `by_stock.csv` | traded_days, kite, icici, dhan, none, both, kite_day_empty, no_bhav_row, frozen, first / last day |
  | `by_date.csv` | per date: kite, icici, dhan, none, no_bhav_row |
  | `overlap.csv` | traded days both sources have (Kite and ICICI; `dhan` is not in `both`) |
  | `none_days.csv` | every NONE traded day with its reason and both labels |
  | `dhan_days.csv` | every DHAN traded day: security_id, symbol, date, reason, dhan_label, dhan_bars |
  | `no_bhav_row.csv` | every NO_BHAV_ROW day with weekday, bars and `minute_volume` of both sides (P104 zero-volume days vs KOVAI-like days with volume) |
  | `report.txt` | the printed totals |
- **Printed:** totals with OK / FAIL sum checks (traded = KITE + ICICI + DHAN + NONE; summary = by_stock = by_date;
  NONE reasons; file rows; summary DHAN; `dhan_days.csv` rows), DAY_EMPTY days loaded from Kite, NO_BHAV_ROW days,
  frozen stocks, peak memory.
- **Exit codes:** 0 done; 1 a sum check failed or the stores changed during the run; 2 refused.

**May run together:**
- The report and the loaders may run with F&O jobs and pytest.
- They may not run with a Kite update / download / fix-*, an ICICI download / plan / checks, `dhan_equity.py update`
  or `equity_update.py`.

## Known limits and open points
- **DHAN days are not covered by the audit's price (#251) and hole (#252) checks**; a DHAN day newer than the newest
  Kite day can change to KITE after the next `equity_minute.py update` (the audit shows it as UPDATE_PENDING).
- **2021-02-24 (NSE outage, trading extended to 17:00)** is an OUTAGE row in `manual_special_sessions.csv`, so its
  15:45-16:59 bars are kept with `regular_hours=True`; its break 11:44-15:45 drops bars inside it (none are stored).
- Calendar days: the `end` time of a special-session row cuts later bars (#282); there is no `start` trim yet
  (P256).
- **KOVAI (S000322):** 434 days with Kite minutes and real volume (for example 3.44 M on 2017-11-03), but no NSE
  bhavcopy row from 2015-01-30 to 2021-08-04. They are NO_BHAV_ROW here. Whether the Kite token is wrong is a separate
  open point, with no handling here.
- **NO_BHAV_ROW (discovery):** 1,763 Kite days in 167 stocks (1,328 with zero volume, 48 with one bar: the P104
  pattern).
