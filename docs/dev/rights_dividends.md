# Rights issues and big dividends

A rights issue or a big dividend lowers the share price without changing the number of shares (HERITGFOOD
20 Jan 2023, rights 1:1 at 5 rupees: last close 351.50, open 174.90; SETCO 2 Jun 2026, dividend 13: last close
28.62, open 15.93). Splits and bonuses have a factor, these have none, so averages, highs and breakouts see a fake
fall. `backfill/equity/rights_dividends.py` reads a hand-made list and adjusts **prices only, never volume**.
A smaller dividend stays a normal fall and is not in the list.

**Why not in `adjustments/`:** those factors also change the number of shares, so they scale `adj_volume` and feed
the Kite / ICICI / Dhan conversion (`minute_scale`). A rights issue / dividend does not change the number of shares;
its factor must never touch volume or a conversion. `adjustments.py` and `demergers.py` are not changed by this
module.

## The list `manual_rights_dividends.csv`
- **Data copy:** `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_rights_dividends.csv` (wins when it exists).
- **Repo backup:** `reference/manual_rights_dividends.csv` (used when there is no data copy). A header-only file is
  valid and means "no factor".
- Columns, all required, in any order: `security_id, ex_date, symbol, kind, factor, new_shares, old_shares, price,
  dividend, prev_close, open, purpose, note`. `ex_date` = the stock's first trading day on or after NSE's ex-date
  (YYYY-MM-DD).
- `kind` `RIGHTS`: `new_shares`, `old_shares` and `price` are numbers > 0, `dividend` blank. `kind` `DIVIDEND`:
  `dividend` > 0, the other three blank. Both: `factor` finite and > 1, `prev_close` > 0.
- `kind` `IGNORE`: `factor` blank, `note` required. It only silences `check` for that stock and day; an IGNORE row
  beside a RIGHTS or DIVIDEND row of the same day is an error.
- `load_list(folder=None)` returns the frame sorted by `security_id`, `ex_date` (`ex_date` as `datetime.date`, the
  numeric columns as float with NaN for blanks, the rest as text). `RightsDividendsError` (file and line in the text)
  for a missing file or column, a blank `security_id`, a bad date, an unknown kind, a bad number, a row that breaks
  its kind's rules, the same `security_id` + `ex_date` + `kind` twice, or an IGNORE row beside another kind of the
  same day.

The first list (2 Jan 2027) has 426 rows, 2015 to 2026: 226 RIGHTS, 189 DIVIDEND, 11 IGNORE. Every row that did not fit the
market, or that NSE's text does not give, was looked at by hand; the reason stands in `note`. The factor stays the formula
also when the market moved differently that day (ONGC and HAL on 23 Mar 2020, the crash). Prices missing in NSE's file came
from the companies' offers (JMCPROJECT, PATINTLOG twice, MEGASOFT, TFL). SHAREINDIA 2023: 17 warrants counted like shares at
700, an assumption that fits the market. IGNORE: DVL (DPL until 2018) five times (the open moved only +0.8 % to -1.2 % on its dividend days, far less than the dividend), rights above the
market price, debentures and warrants.

## The formulas
- `rights_factor(close, new_shares, old_shares, price)` = `close / ((old_shares * close + new_shares * price) /
  (old_shares + new_shares))`; `None` when `price >= close`.
- `dividend_factor(close, dividend)` = `close / (close - dividend)`; `None` when `dividend <= 0` or
  `dividend >= close`.

## What a backtest calls
- `price_factor(security_id, day, folder=None, table=None)`: product of the RIGHTS / DIVIDEND factors of this stock
  with `ex_date > day`; 1.0 without one (so a factor applies before its ex-date and 1.0 on the ex-date itself).
- `adjusted_prices(security_id, start=None, end=None, folder=None)`: the rows of `demergers.adjusted_prices` (splits,
  bonuses and demergers) with `adj_open / adj_high / adj_low / adj_close` also divided by this factor of the row's
  day and `adj_prev_close` by the factor of the day before, plus the column `rights_dividend_factor`.
  `adj_volume`, `demerger_factor`, `look_back_start` and every raw column stay unchanged. An empty history stays an
  empty frame; an unknown `security_id` raises `KeyError`. The list is read once per call. A backtest uses this
  function for the fully corrected prices.
- `day` may be a `date`, a `datetime` or an ISO text; `price_factor` takes an optional `table=None` (a frame from
  `load_list`) so a loop does not read the file again.

## What NSE's file says: `candidates(folder=None)`
Read-only; returns `(candidates, unreadable)`, one candidate per stock, day and kind. Only STOCK securities of the
master's series; the stock is found by ISIN owner, symbol on the ex-date, else symbol 7 days earlier. The day is the
stock's first trading day on or after NSE's ex-date (at most 5 trading days later); `close` is the close on the
trading day before.
- **Rights text:** first number = new shares, second = old shares; premium after `Premium` / `Prem` / `Prm` (`At Par`
  = 0). The price of a right is premium + face value **on that day**: `X` of the first applied event in `events.csv`
  after the day whose `ratio_label` holds `split Rs X -> Rs Y` or `consolidation Rs X -> Rs Y` (a label may also hold
  a bonus), else the input file's `FACE VALUE` (today's value); missing or not a number > 0 -> unreadable. No ratio,
  no premium, debentures, warrants or preference shares -> unreadable.
- **Dividend text:** all amounts after `Rs` / `Re` in the parts that name a dividend (parts split on `/`, not `/-`);
  a part naming split, sub-division, bonus, rights, consolidation, buy back, interest or return of capital is not a
  dividend part. Different rows of one stock and day are added; the same text twice counts once. Dividend >= close
  -> unreadable.
- **Thresholds:** a RIGHTS candidate needs `rights_factor > RIGHTS_MIN` (1.02); a DIVIDEND candidate needs
  `dividend / close >= DIVIDEND_MIN` (5%).
- **Same-day split / bonus / consolidation:** rights use `close / split`; a dividend goes to unreadable with reason
  `split on the same day` when `dividend / (close / split) >= DIVIDEND_MIN`.
- **Market check:** `market = close / split / open`, `fits = abs(market / factor - 1) <= MARKET_TOL` (10%). It is
  information for a person and never changes the factor.
- **Unreadable** rows are only listed when they can matter: `market > RIGHTS_MIN` for rights, `market > 1 / (1 -
  DIVIDEND_MIN)` for dividends, or debenture / warrant / preference rights always. Each has a reason.

## Read-only check
`python -m backfill.equity.rights_dividends check [--folder F]` reads the list, the bhavcopy, the security master,
`events.csv` and the corporate-actions CSVs; it writes no file and takes no lock.
- **WRONG:** a RIGHTS or DIVIDEND row whose stock is unknown, whose `ex_date` is not a trading day of that stock or
  has no trading day before it, whose `prev_close` differs from the stored close before by more than 0.1%, or whose
  `factor` differs from the formula by more than 0.1% (close / split of the same day, as in `candidates`).
- **NEW:** a candidate not in the list (same stock, day and kind; an IGNORE row of that stock and day silences it),
  with close, open, factor, market and `LOOK BY HAND` when it does not fit the market.
- **UNREADABLE:** unreadable rows not in the list (any row of that stock and day silences them).
- **COMING:** rights and dividends after the last stored day: rights always; dividends only when
  `dividend / last stored close >= DIVIDEND_MIN`.
- Last line: `OK` or `LOOK: <n> wrong, <m> new, <k> unreadable`, and the numbers of RIGHTS, DIVIDEND and IGNORE
  rows. Exit codes: 0 OK, 1 something to look at (wrong, new or unreadable), 2 refused (list missing or bad, master /
  factors not built, bad input, or the bhavcopy / security master lock is held). Output is ASCII only.

## Propose
`python -m backfill.equity.rights_dividends propose --out FILE [--folder F]` writes the candidates of
`candidates()` as a CSV with exactly the list's columns (`factor` 6 decimals, `open` of the day, `note` = `fits` or
`LOOK BY HAND`) into a NEW file. `--out` must be absolute, must not exist and must not lie inside the data folder;
otherwise exit 2 and nothing is written. It prints the counts and the unreadable rows. Written atomically, LF line
ends; the result is readable by `load_list`.

## How to add a new row
The data copy wins as a whole file: if there is none yet, first copy the whole repo file there, never a file with
only the new row (it would hide all other rows).

1. Run `propose --out <a new file outside the data folder>` to see the candidates NSE's file gives.
2. Check a candidate by hand (close before, open on the day, the factor, the market check). Add the row to the data
   copy `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_rights_dividends.csv` **and** to the repo copy
   `reference\manual_rights_dividends.csv` (both, so the backup matches).
3. Run `python -m backfill.equity.rights_dividends check`; it should print `OK` (a COMING line is fine).
