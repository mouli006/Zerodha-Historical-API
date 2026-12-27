# Special sessions (Muhurat, budget weekends, special Saturdays, outages)

NSE sometimes trades outside the normal weekday 09:15-15:30 session: the Diwali Muhurat session (an evening, once an
afternoon, sometimes on a Sunday), Union Budget weekends, special Saturdays, and days that opened late after an outage.
This calendar is kept by hand, and `cm_bhav.py --special` fetches the weekend ones into the CM bhavcopy store.
- Code: `backfill/equity/special_sessions.py` (the calendar, read only) and `cm_bhav.py --special [--apply]`
  (`backfill/cm_bhav.py`: `special_plan`, `check_special`, `run(special=True)`).
- Other readers today: `minute_combined` reads `end` and the optional breaks (`session_kind` in the day table;
  `load_minute_best` keeps bars outside 09:15-15:29 on a calendar day, before `end`, and with `guard=True` and
  `regular_hours=True` drops bars inside a break too; `_day_prices` drops them as well), the audit's minute-hole
  check `audit_minutes` reads `start`, `end` and the breaks (`load_breaks`), `cm_bhav.py --special` reads only the
  weekend dates, the ICICI `TOO_MANY_BARS` guard (skipped on calendar days) and `minute_dayempty` (MUHURAT rows
  only) use `date` / `kind`. F&O (`fno.py`, `fno_expiry.py`, `fno_derive.py`, `fno_import.py`) reads `start` / `end`
  for its day window, ready time, holiday rule, banner and progress rows; Dhan equity (`dhan_update.py`,
  `dhan_store.py`) reads `start`, `end` and the breaks for its request window and session hours. No stored minute row
  or label was changed (see "Later use").

## Why (found 27 Oct from the data, read only)
- `cm_bhav.weekdays()` and `run()` asked NSE for Mon-Fri only, so the 11 weekend sessions are missing from the
  bhavcopy. Kite has full minutes for them, labelled `EXTRA_SESSION` (no bhavcopy row).
- **How they were found:**
  - days whose bhavcopy EQ trades were below 40% of the median of the previous 20 trading days (8 days);
  - days on which most Kite stocks start at 15:30 or later (10 days);
  - Kite days that are not in the bhavcopy calendar (11 days, 1,068-2,222 stocks each).
- **Weekday Muhurat days** are in the bhavcopy, and Kite labels them mostly `OK`.
  - 2017-10-19 and 2018-11-07 have no Kite day candle (`DAY_EMPTY`), so `kite_gaps.csv` lists them as
    `KITE_MISSING_SESSION`.
  - ICICI has no minutes on 2015-11-11, and labels the 2025-10-21 afternoon session `SHORT_DAY`. Its SHORT_DAY rule
    exempts only evening sessions from 16:00.
- **2017-07-10** is not a special session but an outage: trading began at 12:30, and Kite shows `VOLUME_DIFF` on 916
  stocks.

## The file `manual_special_sessions.csv`
- **Data copy:** `<EQUITY_DATA_DIR>\NSE_CM_bhav\reference\manual_special_sessions.csv`, next to `manual_mergers.csv`.
  It wins when it exists.
- **Repo backup:** `reference/manual_special_sessions.csv`, which `.gitignore` lets through with `!reference/*.csv`.
  The loader uses it when there is no data copy.
- **Keeping the copies:** after editing the data copy, copy it to the repo and commit. When NSE announces the times of
  a session (e.g. 2027-10-29), enter them in **both** the data copy and the repo copy (`reference\manual_special_sessions.csv`);
  until then they stay blank and a run of that day is refused. The data copy was not created with this change; it is
  placed when the first `--apply` is approved.

| column | meaning |
|---|---|
| `date`, `weekday` | YYYY-MM-DD and Mon..Sun. They must agree. |
| `kind` | `MUHURAT`, `BUDGET_WEEKEND`, `SPECIAL_SATURDAY` or `OUTAGE` |
| `start`, `end` | HH:MM IST. `start`: the first Kite bar. `end`: the close of NSE's normal market. The loader cuts bars from `end` on, so take it from NSE's circular, never from the last Kite bar: on 2016-10-30 and 2017-10-19 Kite stops at 19:15 for most stocks, the market closed at 19:30 (P325). Blank until known. |
| `in_bhavcopy` | `yes` / `no`, as found on 27 Oct. It is information only, so `--special` does not read it. |
| `evidence` | one line: bhavcopy trades vs. the 20-day median, Kite span, median bars, stock count |
| `note` | free text |
| `break_start`, `break_end` | optional, at the end of the header: HH:MM IST. `break_start` = first minute without trading, `break_end` = first minute of trading again (exclusive); blank = no break. A break needs both times, `start` and `end`, with `start < break_start < break_end < end`. |

Rows (22):
- **11 weekend sessions:**
  - BUDGET_WEEKEND: 2015-02-28, 2020-02-01, 2025-02-01, 2026-02-01;
  - MUHURAT: 2016-10-30, 2019-10-27, 2020-11-14, 2023-11-12;
  - SPECIAL_SATURDAY: 2024-01-20 (full day), 2024-03-02 and 2024-05-18 (09:15-12:30 with a break 10:00-11:30:
    45 + 60 = 105 bars).
- **7 weekday Muhurat sessions:** 2015-11-11, 2017-10-19, 2018-11-07, 2021-11-04, 2022-10-24 and 2024-11-01
  (evenings), and 2025-10-21 (13:45-14:45).
- **2 outages:** 2017-07-10 (late open 12:30) and 2021-02-24 (NSE halt 11:40, trades stored up to 11:43, pre-open
  15:30-15:38, normal market 15:45-17:00; one row 09:15-17:00, break 11:44-15:45).
- **2026-11-08:** a Muhurat Sunday, 14:20-15:30.
- **2027-10-29:** a Muhurat Friday (circulars NSE/FAOP/78112 and NSE/CMTR/78111 of 22 Dec 2026), times still blank.
- **Compared on 27 Dec 2026:** the `end` times of the Muhurat sessions and of the two half-day Saturdays (2024-03-02,
  2024-05-18), with exchange circulars, broker and press notices. One differs: 2015-11-11 has 18:46, the market closed at
  18:45; it cuts no stored bar and stays. Not looked up again: the full-day weekend sessions, 2017-07-10 and 2021-02-24.
- **P325 and the audit:** with `end` 19:30 the window of the minute-hole check on 2016-10-30 and 2017-10-19 is 60 minutes
  (18:30-19:29) instead of 46. A stock whose last bar is 19:14 or earlier can get a new row in `minute_holes.csv` (a flag
  only; no bar, gap or exit code changes).

## Loader (`backfill/equity/special_sessions.py`)
- `load_special_sessions(folder=None)` returns the 8 old columns sorted by date (`date` as `datetime.date`, the rest
  as text). It raises `SpecialSessionsError`, naming the file and line, on:
  - a missing file or column;
  - a bad date, or a weekday that does not match the date;
  - an unknown kind;
  - a time that is not HH:MM;
  - `in_bhavcopy` other than yes / no;
  - a date listed twice;
  - with the optional break columns: a bad time, only one of the two given, a break without `start` / `end`, or not
    `start < break_start < break_end < end`.
- `load_breaks(folder=None)` returns `{date: (break_start minute, break_end minute)}` (break_end exclusive; `{}`
  without the columns). `session_times(day, folder=None)` returns `None` for an ordinary day, else
  `(kind, start, end)` with `datetime.time` or `None` for a blank time.
- `session_kind(day, folder=None)` returns the kind or `None` (`day` is a date or `YYYY-MM-DD`).
  `is_special(day, folder=None)` returns a bool.
- `weekend_dates(folder=None)` returns the Saturday / Sunday rows (what `--special` asks for).
- `path_of(folder)` returns the file in use; `data_copy(folder)` returns the data-copy path.
- It imports only `config` and pandas (no F&O module; `tests/test_equity_imports.py`). The file is read once per call.

## `cm_bhav.py --special [--apply]`
- **Arguments:** it runs alone, with `--folder`, `--sleep` and `--no-browser`. `--apply` without `--special`,
  or `--special` with a date, `--from/--to`, `--missing`, `--offline` or `--force`, is an argparse error (exit 2).
  A bad calendar or a busy lock gives exit 2.
- **`special_plan(folder, now)`** gives each weekend row one status (read only; the db is opened `mode=ro`):

  | status | meaning |
  |---|---|
  | `in store` | already ok in the db |
  | `future` | after today, or today before 19:00 IST without a saved zip |
  | `in raw/` | a zip was saved there by hand: it is read, with no request |
  | `to ask` | everything else |

- **Dry run (the default), `check_special`:**
  - **Refuses** (`LockBusy`) while a run holds `NSE_CM_bhav\.lock`. It checks with `locks.held`, which only reads,
    so the lock file is not rewritten.
  - **Asks NSE** for each `to ask` date in its `formats_for()` order, holding the answer in memory.
  - **A found file** is written to a `tempfile.mkdtemp()` folder outside the store and checked with `parse_zip`. The
    folder is removed afterwards. It is shown as `found (format): rows, EQ/BE/BZ rows, EQ trades <- URL`, or as
    `bad file: <BadFile text>`.
  - **No file:** `not found: 404 for <url>` on a 404, `failed: <error>` on another error.
  - **Write set:** what an `--apply` would write:
    - the raw/ zips;
    - the parquet years it rebuilds, each marked `touched` (a found day in it) and / or `stale` (`stale_years()` on
      the db: the parquet already differs from the db; `run()` rebuilds those too);
    - a db row per day asked that has a file, `days.csv` and `cm_bhav.log`.
  - **Writes nothing** in the store (no db, `days.csv`, log or lock). Exit 0, or 1 when a file is bad or a download
    failed.
- **`--apply`:**
  - **What runs:** `run(folder, days, special=True)` on the `to ask` and `in raw/` days. Only those weekend dates
    pass the weekday filter.
  - **A file found** goes the normal way: an atomic `write_bytes` into `raw\<YYYY>\`, `parse_zip`, `set_day` ok, the
    touched and stale years' parquet rebuilt, then `days.csv`.
  - **No file** (a 404, before 19:00, or a failed download) records **nothing**: no db row, no `holidays.log`
    line. It is counted `not_found` (printed "not found at NSE") or `failed` (exit 1, listed with the path to save it
    under by hand).
  - **A bad zip** is recorded `failed` as on a weekday, and the zip stays in raw/.
  - **Under the same lock** as every `cm_bhav.py` run.
- **A second dry run** after an apply shows the found days `in store`: no request for them, no raw/ zip and no year
  to rebuild.
- **Every other mode is unchanged:** a weekend date given by hand is refused, and `--from/--to` / `--missing` list
  weekdays only. `--offline` still reads every zip in raw/, weekend ones included.

## F&O and Dhan equity on a special day
- **F&O** (`backfill/fno.py`; `fno_expiry.py`, `fno_derive.py`, `fno_import.py`): the download window is
  `day_window(day)` = 09:00-16:00 on an ordinary day, on a special day with times from `min(09:00, start)` to
  `max(16:00, end + 30 minutes)` at most 23:59; `ready_at(day)` is the later of today's value and `end + 15 minutes`.
  Every fetch, log line, holiday message and progress row uses that window. On a special day with times but no
  candles `holiday()` still returns `"holiday"` and removes the folder this run made, but writes no `holidays.log`
  line (the day is asked again next run). A special day without `start` / `end` is refused by `too_early()` on the
  day itself and later (nothing saved, no holiday logged): `missing_dates` leaves it out and a picked range skips
  it. `days_without_times()` names those window days (up to today, not a logged holiday, not a complete saved day)
  and `without_times_note()` turns them into one sentence (`Not saved: 2027-10-29, because NSE's times are missing
  in manual_special_sessions.csv. Add the times, then download again.`); `run_missing` logs it (returning
  `too_early`, CLI exit 1, when `--missing` skipped a day and nothing failed or waits, or when a range had only such days), the pages show it (`without_times` in the window answer only when there is such a day, a hint
  under the missing-days button) and `fno_import.missing_report` names the days instead of "no day of the window is
  missing". `fno_expiry.page_info` adds one yellow banner line per such day from 10 days before to 10 days after today (red
  stays red). An unreadable list (a typing
  mistake in a time) means ordinary hours, one line in the download's `run.log`, and no `holidays.log` line for a day
  without candles: it is asked again when the list is right.
- **Dhan equity** (`backfill/equity/dhan_update.py`, `dhan_store.py`): `day_window(day)` uses the same rule for its
  request; `update` and `compare` read the list from their `folder`. On a special day with times `day_row(...,
  hours=...)` takes the session `start` to `end` (end exclusive) without the break for `session_*`, `bars_outside`
  and the labels, and `compare` filters its bars with the same hours. A special target day without times raises
  `DhanUpdateError` before any Dhan call and writes nothing. An unreadable list means ordinary hours and one log line.

## A Sunday session (2026-11-08): what each tool does (read on 27 Oct; F&O row corrected 27 Dec 2026)
| tool | behaviour |
|---|---|
| `equity_update.py` | Its bhavcopy step is `cm_bhav.py --missing` (weekdays only), so the Sunday is never asked. It is not a holiday or a failure: it never appears in `days.csv`. The later steps work from the parquet and never see it. Run `cm_bhav.py --special --apply` after adding the date (with times) to the file. |
| `cm_bhav.py 2026-11-08` | refused (exit 2, "is a Sunday"); `--from/--to` skip it |
| `equity_minute.py update` | `target_day()` counts a weekend day only once its bhavcopy is in the store. A run before Tue 01:00 targets Fri 11-06. The run after Tue 01:00 targets Mon 11-09, and `Runner.append` fetches Sat..Mon, so Kite's Sunday bars are stored, labelled `EXTRA_SESSION`. |
| `icici_minute.py` | The work list holds bhavcopy days only, so the Sunday is never asked. |
| F&O `nifty_daily.py` / dashboard | `missing_dates` walks every calendar day, and a weekend ends only at the holiday check (no candles for the nearest future and none for the spot). A session outside 09:00-16:00 was **not** downloaded before this change (P73): the window is now the special row's `min(09:00, start)` to `max(16:00, end + 30 minutes)`. On a Muhurat Sunday the future has candles, so the day is downloaded and saved like a weekday; with times and no candles the day returns `"holiday"` without a `holidays.log` line; with times blank it is refused (`too_early`), nothing saved. The bhavcopy check asks NSE/BSE; a 404 gives `not_available` (PENDING, `bhavcopy.log`), not a failure. |

## Later use (not built)
- Checks and loaders should read the calendar only through `special_sessions` (`session_kind` / `is_special`):
  - Kite / ICICI labels: an evening or afternoon session instead of `SHORT_DAY`, and `EXTRA_SESSION` dropped once
    the bhavcopy has the day;
  - `target_day`, and the weekday bars filter.
- **Before an `--apply` on the real store**, the weekend days become new input for:
  - the master, adjustments, exits and index membership (via `equity_update.py`);
  - the Kite / ICICI minute inputs: the bhavcopy cache is rebuilt, and the trading-day list gains weekend days;
  - a weekend Kite day candle that is missing could become a `KITE_MISSING_SESSION` row;
  - the ICICI plan could add weekend days for dead stocks.

  Estimate these read-only first. Stored minute labels are not rewritten by this change.

## Tests (`tests/test_special_sessions.py`)
- **The calendar:**
  - the repo copy is used without a data copy (22 rows, 12 weekend dates incl. 2026-11-08), and the data copy wins;
  - `session_kind` for each kind, a date string, an ordinary day giving `None`, and `is_special`;
  - each validation error, naming the file.
- **The dry run** (a fake `CmClient` session on the cm_bhav fixtures re-dated to a Saturday before the UDiFF switch
  and a Sunday after it):
  - found (old / UDiFF), not found, future and weekday rows not asked;
  - the store byte-identical (the lock included) and the temp folder removed;
  - the request list and the write set (touched; stale when a year parquet is missing);
  - an empty folder left empty;
  - a zip in raw/ read without a request;
  - today before / after 19:00;
  - a bad file and a failed download.
- **The apply:**
  - only the found days are in raw/, the db and their years' parquet;
  - other years are byte-identical;
  - a not-found day leaves no db row, `holidays.log` or file;
  - no `.part` / `.tmp` left;
  - the second dry run asks only the not-found date and has nothing to write; with everything found, it makes
    0 requests;
  - a failed download records nothing (exit 1).
- **The CLI:** the printed list and write set, exit codes (bad file 1, argument errors 2, bad calendar 2, busy lock 2
  for both modes), and the not-found line after an apply.
- **Unchanged weekday behaviour:** a weekend date by hand is refused, `weekdays()` gives Mon-Fri only, and `run()`
  without `special` asks nothing for a weekend day.
