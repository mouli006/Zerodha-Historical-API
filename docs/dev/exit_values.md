# Exit values

What one held share of a stock that has left NSE is worth after its last trading day
(`backfill/equity/exit_values.py`, CLI `python -m backfill.equity.exit_values check`). Read only: no network, no
broker, no file written, no lock taken.

**The rule:** a holder who really got value gets the **last NSE close**; no value or no proof = **zero**.
`exits.py` only suggests a treatment (`suggested_treatment`), and that suggestion is **not used** here: it cannot
tell two "suspension: capital reduction" stocks apart (SUPPETRO holders lost nothing, RUCHISOYA holders kept 1
share of 100). The hand-made list records the decision for each stock; the rule below covers the rest.

**When the value may be used:** only **after** the stock's last trading day. A backtest must never sell a holding
earlier because it knows the exit (that would be look-ahead).

## The list `manual_exit_values.csv`
- **Data copy:** `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_exit_values.csv` (wins when it exists).
- **Repo backup:** `reference/manual_exit_values.csv` (used when there is no data copy).
- Columns, all required, in any order: `security_id, last_date, symbol, value, why`. `last_date` = the stock's
  last trading day (YYYY-MM-DD). `value` = `LAST_CLOSE` or `ZERO`. `why` = the reason or source, never blank.
- `load_exit_values(folder=None)` returns the frame sorted by `security_id` (`last_date` as `datetime.date`, the
  rest as text). `ExitValuesError` (file and line in the text) for a missing file or column, a bad date, a blank
  `security_id`, an unknown value, a blank `why`, or the same `security_id` twice. The file is read once per call.

The first list (27 Dec 2026) has 138 rows: every SUSPENDED (44) and UNKNOWN (91) stock of the exit list and 3 RELISTED
ones that came back after a capital reduction; 46 LAST_CLOSE, 92 ZERO. 29 of the LAST_CLOSE rows are stocks that NSE
circular NSE/CML/28574 took off its list on 30 Jan 2015. `why` says when a stock was not looked up: it is ZERO until
there is proof. A partly saved value also counts as ZERO (MONNETISPA: 33 of 100 shares kept). Mergers follow the rule;
they were not looked up one by one for a total loss.

## What a backtest calls
- `exit_value(security_id, folder=None, table=None)`: `None` when the stock is not in the built exit list (it still
  trades, or stopped at most 60 trading days ago). Else a dict: `security_id`, `symbol` (last symbol),
  `last_date` (`datetime.date`), `last_close` (raw), `reason` (from the exit list), `value`, `price`, `source`,
  `why`:
  1. `instrument_kind` other than `STOCK`: `value` `NOT_APPLICABLE`, `price` `None`, `source` `rule`.
  2. The stock is in the list: `value` from the list, `source` `list`, `why` from the list. If the list's
     `last_date` differs from the exit list's `last_date`, `ExitValuesError` naming both dates (the stock traded
     again, so the decision is old).
  3. Else by reason, `source` `rule`, from one dict constant `RULE_VALUES`: `MERGER`, `VOLUNTARY_DELISTING`,
     `MOVED_TO_SME`, `RELISTED` = `LAST_CLOSE`; `LIQUIDATION`, `COMPULSORY_DELISTING`, `SUSPENDED`, `UNKNOWN` =
     `ZERO`. Any other reason of a `STOCK` raises `ExitValuesError`.
  - `price` = the raw last close as float for `LAST_CLOSE` (`ExitValuesError` when it is missing, not finite or
    `<= 0`); `0.0` for `ZERO`; `None` for `NOT_APPLICABLE`. For `ZERO` the last close does not matter.
  - An unknown `security_id` (not in the exit list's status table) raises `KeyError`. `exits.NotBuilt` passes
    through unchanged.
  - `table` = a frame from `load_exit_values`, so a loop does not read the file again.
- `exit_values(folder=None)`: one row per `STOCK` of the exit list with the same fields as columns
  (`VALUE_COLUMNS`), sorted by `security_id`; reads the list once. An empty exit list gives an empty frame with
  the columns.

## Read-only check
`python -m backfill.equity.exit_values check [--folder F]` reads the list and the built exit list only. It writes
no file and takes no lock. It prints (plain ASCII) and returns `{"wrong": [...], "new": [...], "lines": [...]}`:
- **WRONG:** a list row whose stock is unknown, is not in the exit list, is not a `STOCK`, or whose `symbol` (any
  symbol the stock ever had) or `last_date` does not fit the exit list; also a stock whose `price` cannot be made.
  One bad stock does not stop the check.
- **NEW:** a `STOCK` of the exit list that is not in the list and has reason `SUSPENDED` or `UNKNOWN`, or reason
  `RELISTED` with `capital reduction` (any case) in its `note`. One line each: symbol, security_id, last date,
  last close, reason, note. A plain `RELISTED` stock is not NEW.
- Last line: `OK` or `LOOK: <n> wrong, <m> new`, then the numbers of stocks with `LAST_CLOSE` and with `ZERO`,
  and how many of all came from the list.
- Exit codes: 0 OK, 1 something to look at, 2 refused (list missing or bad, exit list not built, or
  `exits/.lock` is held via `backfill.locks.held`).

## How to add a new stock
The data copy wins as a whole file: if there is none yet, first copy the whole repo file there, never a file with
only the new row (it would hide all other rows).

1. Find the stock's `security_id` and its last trading day (the `last_date` of its row in `<data folder>/exits/`
   `exits.csv`), and its raw last close.
2. Add the row to the data copy `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_exit_values.csv` **and** to the
   repo copy `reference\manual_exit_values.csv` (both, so the backup matches).
3. Run `python -m backfill.equity.exit_values check`; it should print `OK` (or only explain the other stocks
   still to look at).

## Tests
`tests/test_exit_values.py`: a small built exit list written directly in `tmp_path` (real `EXIT_COLUMNS` /
`STATUS_COLUMNS`, calendar, `build_info.json`, empty master `events.csv`); no machine data folder, no `.env`, no
repo list.
