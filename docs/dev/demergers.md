# Demerger prices

On a demerger day the share price falls because a part of the company leaves it (RELIANCE 20 Jul 2023: last close
2841.85, open 2580). Splits and bonuses have a factor, demergers have none, so averages, highs and breakouts see a
fake fall. `backfill/equity/demergers.py` reads a hand-made list of demergers and adjusts **prices only, never
volume**.

**Why not in `adjustments/`:** those factors also change the number of shares, so they scale `adj_volume` and feed
the Kite / ICICI / Dhan conversion (`minute_scale`). A demerger does not change the number of shares; its factor
must never touch volume or a conversion. `adjustments.py` is not changed by this module.

## The list `manual_demergers.csv`
- **Data copy:** `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_demergers.csv` (wins when it exists).
- **Repo backup:** `reference/manual_demergers.csv` (used when there is no data copy).
- Columns, all required, in any order: `security_id, ex_date, symbol, action, factor, prev_close, open, evidence,
  purpose`. `ex_date` = the first trading day without the demerged part (YYYY-MM-DD).
- `action` `FACTOR`: `factor` is a finite number > 1 (last close before / open of the ex-date, with a split of the
  same day taken out).
- `action` `RESTART`: `factor` is blank. No reliable number exists; averages and highs must start again on that day.
- `load_demergers(folder=None)` returns the frame sorted by `security_id`, `ex_date` (`ex_date` as `datetime.date`,
  `factor` as float, NaN for RESTART, the rest as text). `DemergersError` (file and line in the text) for a missing
  file or column, a bad date, a blank `security_id`, an unknown action, a bad FACTOR / RESTART factor, or the same
  `security_id` + `ex_date` twice. The file is read once per call.

The first list (27 Dec 2026) has 131 rows, 2015-02-02 to 2026-10-08: 121 FACTOR and 10 RESTART. Source: every NSE corporate
action that names a demerger or a scheme and moved the price by 2% or more (NTPC 2015 and RADIOCITY 2023 gave out bonus
debentures / preference shares). RESTART = first day too wild (open and close more than 10% apart: IDFC, NMDC, SIEMENS, CHEMBOND,
ALLCARGO 2025, ADANIENT 2015, ABIRLANUVO, CGPOWER, SINTEX) or no clean number (UEL: shares also cut). One exception:
ADANIENT 2018-04-05 is over 10% too, but stays FACTOR because its open fits the first price of Adani Green. Kite's own demerger
adjustment is not used: for RELIANCE 2023 and ITC 2025 it is the split of the tax cost, not the market price.

## What a backtest calls
- `demerger_factor(security_id, day, folder=None, table=None)`: product of the FACTOR rows of this stock with
  `ex_date > day`; 1.0 without one. A price of `day` divided by it is on today's scale (so a factor applies before
  its ex-date and 1.0 on the ex-date itself).
- `look_back_start(security_id, day, folder=None, table=None)`: the newest RESTART `ex_date <= day` of this stock,
  else `None`. Prices before that date must not be compared with prices from that date on.
- `adjusted_prices(security_id, start=None, end=None, folder=None)`: the rows of `adjustments.adjusted_history` with
  `adj_open / adj_high / adj_low / adj_close` divided by the demerger factor of the row's day and `adj_prev_close`
  divided by the demerger factor of the day before (so on a FACTOR ex-date it is on the same scale as that day's
  `adj_open`), plus two new columns: `demerger_factor` (float) and `look_back_start` (date or None, per row).
  On 4 ex-dates (AJMERA 2024, AGI 2019, AHLEAST 2022, SFCL 2015) NSE's own `prev_close` is not the last close, so
  `adj_prev_close` is off there: for a gap use the `adj_close` of the row before.
  `adj_volume` and every raw column stay unchanged. An empty history stays an empty frame; an unknown
  `security_id` raises `KeyError`. The list is read once per call.
- A backtest uses `rights_dividends.adjusted_prices` for the fully corrected prices (demergers plus rights issues
  and big dividends).
- `day` may be a `date`, a `datetime` or an ISO text. `demerger_factor` and `look_back_start` take an optional
  `table=None` (a frame from `load_demergers`) so a loop does not read the file again.

## Read-only check
`python -m backfill.equity.demergers check [--folder F]` reads the list, the bhavcopy (`adjustments.price_rows`,
kind STOCK), the security master, `events.csv` and the corporate-actions CSVs. It writes no file and takes no lock.
- **WRONG:** a list row whose stock is unknown, whose `ex_date` is not a trading day of that stock or has no
  trading day before it, or a FACTOR row whose factor differs by more than 0.1% from
  `close_prev_day / open / split`, where `split` is the factor of an applied (`applied = Y`) event of that stock on
  that day, else 1.
- **NEW:** a corporate action not in the list whose purpose names a demerger (`DEMERGER`, `DE-MERGER`, `DE MERGER`,
  `SPIN OFF`, `SPIN-OFF`, `HIVE OFF`, `HIVE-OFF`) or a scheme (`ARRANGEMENT`, `AMALGAMATION`, `RESTRUCTUR...`,
  the word `SCHEME`), any case, where `abs(1 - split / (close_prev_day / open)) >= 0.02` on the stock's first
  trading day on or after the ex-date (at most 5 trading days later). The stock is the ISIN owner, else the symbol
  on the ex-date, else the symbol 7 days earlier. One line each: symbol, security_id, day, prev close, open,
  percent, suggested factor (4 decimals), close / open of that day, purpose; the same stock and day only once.
- **COMING:** a matching corporate action after the last stored day, listed with its date.
- Last line: `OK` or `LOOK: <n> wrong, <m> new`, and the numbers of FACTOR and RESTART rows.
- Exit codes: 0 OK, 1 something to look at (wrong or new), 2 refused (list missing or bad, master / factors not
  built, bad input, or the bhavcopy / security master lock is held via `backfill.locks.held`).
- `check(folder)` returns `{"wrong": [...], "new": [...], "coming": [...], "lines": [...]}`.

## How to add a new demerger
The data copy wins as a whole file: if there is none yet, first copy the whole repo file there, never a file with only
the new row (it would hide all other rows).

1. Find the stock's `security_id` and the ex-date (first trading day without the demerged part); take the last
   close before and the open on that day from the bhavcopy.
2. Add the row to the data copy
   `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_demergers.csv` **and** to the repo copy
   `reference\manual_demergers.csv` (both, so the backup matches).
3. Run `python -m backfill.equity.demergers check`; it should print `OK`, and a WRONG / NEW line names the row or the
   stock to look at. A NEW line whose `open` and `close` are more than 10% apart, or without a real opening price, is a
   RESTART row, not a FACTOR row.
