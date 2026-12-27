# F&O expiry dates and the expiry banner (#259)

Why (P188): NIFTY's weekly expiry moved to **Mon 9 Nov 2026** (Tue 10 Nov was an exchange holiday). The F&O card's
"Week expiry" line showed the date, but quietly; the "Today is expiry" line (`success.html`, from `today_is_expiry`) shows
only on the expiry day, only for the index picked on the card, and only after the window loads. Nothing warned on Fri 6 Nov
or Mon 9 Nov, and NIFTY 8 + 9 Nov were lost on Kite.

## Module `backfill/fno_expiry.py`
F&O side: reads the special-sessions calendar through `fno` (`backfill.equity.special_sessions`), no network, writes nothing.
- Source: the **live** stores (`live_store(source)` = `config.default_fno_folder(source, True)`: the with_zero_volume
  store under `FNO_RAW_KITE` / `FNO_RAW_DHAN`, else the base folder), their `expiries_seen.csv` via `fno.read_expiries`
  (every run updates it through `load_window` -> `record_expiries`). The base and without_zero_volume stores' copies stop
  updating, so they are never read. A moved weekly is listed weeks ahead (8 Dec 2026 was first seen 5 Nov), so a file a
  few days old still knows the next expiry.
- When a page already holds today's live list (`dashboard.LIVE` for Kite, `dhan.LIVE` for Dhan, filled by the date
  picker's window call) it is used instead and marked `"live"`; otherwise `"saved"`, or `"none"` without a file.
- `upcoming(expiries, today, n=3)`; next expiry = Kite's first, else Dhan's.
- `compare(underlying, kite, dhan, n=2)`: Kite and Dhan must agree on the next 2 expiries; else
  `NIFTY: Kite says Tue 08 Dec, Tue 15 Dec, Dhan says Mon 07 Dec, Tue 15 Dec. Check the exchange circular.`
- `moved_reason(expiry, weekday)` (weekday = `config.weekly_expiry_weekday(underlying)`, which stays as before: the
  `date_window` fallback and now also "the usual weekday"):
  `Mon 09 Nov: one day before the usual Tuesday (Tue 10 Nov), usually an exchange holiday.` (no holiday list exists in
  the code, hence "usually").
- `eve(expiry)` = the last weekday (Mon-Fri) before it (Fri 06 Nov for Mon 09 Nov). Not holiday-aware.
- `banner(nexts, now, saved)` -> `{"level": "red" | "yellow" | "", "lines": [...]}`:
  - **yellow** the whole eve: `⚠ NIFTY expires on Mon 09 Nov (next trading day). That evening after 15:40 download NIFTY first (Kite, then Dhan), then SENSEX (rule 33).`
  - **red** on the expiry day: `⚠ NIFTY expires TODAY Mon 09 Nov. After 15:40 download NIFTY first (Kite, then Dhan), then SENSEX (rule 33).` The time is `fno.ready_at(day)`: 15:40, from 2026-12-07 on 15:45.
  - both the same day: `⚠ NIFTY and SENSEX expire TODAY ... download NIFTY first (Kite, then Dhan), then SENSEX (Kite, then Dhan) (rule 33).`
  - red ends when the expiring index's expiry-day folder **with summary.csv** exists in both the Kite and the Dhan live
    store (`day_saved`), else at midnight (the date changes).
  - a special-session day of `manual_special_sessions.csv` without `start` / `end` from 10 days before to 10 days after
    today adds one yellow line (`level` at least `yellow`; red stays red), naming the day, its kind and the missing
    times; without such a day the banner is exactly as before. `ready_at(day)` in the lines includes a special day's
    `end + 15 minutes`.
- `page_info(now, env, live, weekday)` -> `{"today", "indexes": [{underlying, next, next_text, kite, dhan, origin, agree,
  mismatch, reason}], "line", "banner"}`; `line` e.g.
  `NIFTY next expiry Tue 08 Dec · SENSEX next expiry Thu 03 Dec (Kite = Dhan)` (or `Kite ≠ Dhan`, `one broker's list
  only`, `no saved expiry list yet`). `safe_page_info` never raises (a page always loads). `report(info)` = the CLI lines
  in ASCII (`plain`: a cp1252 console can't print ⚠ / ≠).

## Pages
- `dhan.expiry_info(kite_live)` builds the boot data for both pages (`dashboard.success` passes its `LIVE`; the Dhan page
  reads `dashboard.LIVE` from `sys.modules` when loaded): `boot.fno.expiries`. Worked out at page load: reload the page to
  refresh it.
- `ExpiryLine` in `success.html`, above the bhavcopy banners on both pages: the banner lines (red `banner bad` for TODAY,
  else yellow), a yellow line per Kite ≠ Dhan, the summary line, and a quiet line per moved expiry. The old
  "Today is expiry" line on the card stays.

## CLI
`python nifty_daily.py --expiries`: offline (no sign-in, no lock, writes nothing), exit 0. Per index: the next 3 expiries
from Kite and Dhan with their origin, `Kite = Dhan (next 2): yes / NO`, a `WARNING` line on a mismatch, a `Moved:` line,
then `Banner: ...` (`!!` for ⚠).

Tests: `tests/test_fno_expiry.py`.
