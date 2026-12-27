"""#260 part 1: the daily Dhan 1-minute download of every live stock (update) and the read-only Dhan-vs-Kite report
(compare). The store is backfill/equity/dhan_store.py; the client backfill/equity/dhan_client.py; the ids
backfill/equity/dhan_scrip.py. The Kite store, the bhavcopy and the security master are only read.

update: the target day = the newest bhavcopy day (or --target, which must have bhavcopy rows); the universe = every
security of kind STOCK with an EQ / BE / BZ row that day; one call per matched stock (09:00-16:00), paced by
backfill.fetch.RateLimiter and retried by fetch_chunk; each stock-day is written as it comes. It refuses while its own
lock, the Kite store's lock (equity_minute.py update), equity_update.py, a bhavcopy download / master build or a Dhan
F&O download holds its lock (the F&O download shares Dhan's Data API limit, D256). docs/dev/dhan_equity.md."""
import glob
import os
import statistics
import time
from datetime import datetime, time as dtime

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

import config
from backfill.cm_bhav import store_dir
from backfill.equity import dhan_client as dc
from backfill.equity import dhan_scrip as dsc
from backfill.equity import dhan_store as ds
from backfill.equity import fo_list as fl
from backfill.equity import minute_plan as mp
from backfill.equity import minute_store as ms
from backfill.equity import security_master as sm
from backfill.equity import special_sessions as ss
from backfill.fetch import AuthStop, ChunkFailed, RateLimiter, StopJob, fetch_chunk
from backfill.locks import LockBusy, RunLock, held

SERIES = ("EQ", "BE", "BZ")
UPDATE_LOCK = "equity_update.lock"          # backfill/equity/update.py LOCK (equity_update.py)
PROGRESS_EVERY = 250
REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
# compare: flag limits (flag only, never a failure)
LAST_LIMIT, HIGHLOW_LIMIT, VOLUME_LIMIT, BARS_LIMIT = 0.5, 2.0, 5.0, 5
FLAGS = ["ONE_SOURCE", "LAST_CLOSE", "HIGH_LOW", "VOLUME", "BARS"]
WORST = 20
COMPARE_COLUMNS = ["security_id", "symbol", "series", "dhan_bars", "kite_bars", "both_bars", "only_dhan", "only_kite",
                   "dhan_traded", "kite_traded", "both_traded", "only_dhan_traded", "only_kite_traded", "fill_bars",
                   "dclose_max_pct", "dclose_median_pct", "dhan_last", "kite_last", "dlast_pct", "dhigh_pct",
                   "dlow_pct", "dvolume_pct", "bhav_high", "bhav_low", "bhav_last", "bhav_volume",
                   "dhan_high_vs_bhav_pct", "dhan_low_vs_bhav_pct", "dhan_last_vs_bhav_pct",
                   "dhan_volume_vs_bhav_pct", "kite_high_vs_bhav_pct", "kite_low_vs_bhav_pct",
                   "kite_last_vs_bhav_pct", "kite_volume_vs_bhav_pct", "dhan_check", "flags"]


class DhanUpdateError(Exception):
    """Refused before any Dhan call: bad arguments, not built, no bhavcopy for the target (exit 2)."""


class Busy(DhanUpdateError):
    """A lock is held / a writer runs (exit 4)."""


class StopAnswer(DhanUpdateError):
    """Dhan refused the token or the plan, or no valid token (exit 3)."""


class CountingLimiter(RateLimiter):
    def __init__(self, rate):
        super().__init__(rate)
        self.n429 = 0

    def on_429(self):
        self.n429 += 1
        super().on_429()


def now_ist(now=None):
    now = now or datetime.now(mp.IST)
    return now.replace(tzinfo=mp.IST) if now.tzinfo is None else now.astimezone(mp.IST)


def inside_repo(path):
    full = os.path.abspath(path).lower()
    try:
        return os.path.commonpath([full, REPO.lower()]) == REPO.lower()
    except ValueError:
        return False                         # another drive


def check_folder(name, path):
    if not os.path.isabs(path):
        raise DhanUpdateError(f"{name} must be an absolute path: {path}")
    if inside_repo(path):
        raise DhanUpdateError(f"{name} {path} lies inside the repo; choose a data folder")


def dhan_fno_locks(env):
    """Every Dhan F&O root's .lock (<root>/<UNDERLYING>_FnO_1min/.lock) under FNO_RAW_DHAN (+ with / without)."""
    roots = {config.fno_raw_dir("dhan", v, env) for v in (None, "with", "without")}
    return sorted(p for r in roots if r for p in glob.glob(os.path.join(r, "*_FnO_1min", ".lock"))), sorted(roots)


def lock_probes(folder, root, env, kite=True):
    """[(path, what)] of every lock that must be free."""
    out = [(ds.lock_path(root), "a Dhan equity run (dhan_equity.py)")]
    if kite:
        out += [(mp.lock_path(folder), "the Kite 1-minute store (equity_minute.py update / fix)"),
                (os.path.join(folder, UPDATE_LOCK), "equity_update.py"),
                (os.path.join(store_dir(folder), ".lock"), "a bhavcopy download (cm_bhav.py)"),
                (os.path.join(sm.out_dir(folder), ".lock"), "a security master build")]
    return out


def check_locks(folder, root, env, log, fno=True):
    probes = lock_probes(folder, root, env)
    roots = []
    if fno:
        fno_locks, roots = dhan_fno_locks(env)
        probes += [(p, "a Dhan F&O download (shares Dhan's Data API limit)") for p in fno_locks]
    busy = [(p, w) for p, w in probes if held(p)]
    log(f"lock check: {len(probes)} lock files probed, held {len(busy)}")
    for p, w in probes:
        log(f"  {'HELD' if held(p) else 'free'}  {p}  ({w})")
    if fno:
        log(f"  Dhan F&O roots searched: {'; '.join(roots) or 'none'}")
    if busy:
        raise Busy("; ".join(f"{w} holds {p}" for p, w in busy) + ". Run after it ends.")


def bhav_days(folder):
    """(newest bhavcopy day, path of its year file)."""
    files = sm.year_files(store_dir(folder))
    if not files:
        raise DhanUpdateError(f"No bhavcopy parquet files in {store_dir(folder)}. Run cm_bhav.py first.")
    newest = files[-1]
    days = pq.read_table(newest, columns=["date"]).column("date").unique().to_pylist()
    return max(sm.as_date(d) for d in days)


def bhav_rows(folder, day):
    """The target day's bhavcopy rows of series EQ / BE / BZ (empty frame when none)."""
    path = os.path.join(store_dir(folder), f"{day.year}.parquet")
    if not os.path.isfile(path):
        return pd.DataFrame(columns=["date", "symbol", "series", "isin"] + ds.BHAV_FIELDS)
    df = pq.read_table(path, columns=["date", "symbol", "series", "isin"] + ds.BHAV_FIELDS,
                       filters=[("date", "=", day), ("series", "in", list(SERIES))]).to_pandas()
    return df.reset_index(drop=True)


def universe_of(folder, day, log):
    """(universe rows, counts): every STOCK security with an EQ / BE / BZ bhavcopy row on day."""
    rows = bhav_rows(folder, day)
    if rows.empty:
        raise DhanUpdateError(f"No EQ / BE / BZ bhavcopy rows for {day} {day:%a} in {store_dir(folder)}: not a "
                              "trading day, or the bhavcopy is not stored yet (run python equity_update.py first).")
    try:
        m = sm.load_master(folder)
    except sm.SecurityMasterError as e:
        raise DhanUpdateError(str(e))
    owner, kind = m["isin_owner"], m["kind"]
    out, seen, not_stock, unknown = [], set(), 0, []
    for r in rows.sort_values(["symbol", "series"]).itertuples():
        sid = owner.get(r.isin)
        if not sid:
            unknown.append(r.symbol)
            continue
        if kind.get(sid) != "STOCK":
            not_stock += 1
            continue
        if sid in seen:
            continue
        seen.add(sid)
        out.append({"security_id": sid, "symbol": r.symbol, "series": r.series, "isin": r.isin, "date": day,
                    "bhav": {f: getattr(r, f) for f in ds.BHAV_FIELDS}})
    if unknown:
        log(f"note: {len(unknown)} bhavcopy rows have an ISIN the security master does not know (build it after the "
            f"bhavcopy): {', '.join(unknown[:20])}{' ...' if len(unknown) > 20 else ''}")
    return out, {"bhav_rows": len(rows), "not_stock": not_stock, "unknown_isin": len(unknown)}


def free_name(path):
    """path, else path_b, path_c ... (a file or folder that is never overwritten)."""
    if not os.path.exists(path):
        return path
    base, ext = os.path.splitext(path)
    for c in "bcdefghijklmnopqrstuvwxyz":
        p = f"{base}_{c}{ext}"
        if not os.path.exists(p):
            return p
    raise DhanUpdateError(f"No free name next to {path}")


def _special_info(folder=None):
    """({date: (kind, start, end)}, {date: (break_start, break_end)}, error text) of the special-sessions calendar in
    folder; (None, None, error) when it cannot be read. Never raises."""
    try:
        df = ss.load_special_sessions(folder)
        breaks = ss.load_breaks(folder)
    except Exception as e:      # any broken file (a bad time, a wrong encoding): an ordinary day must still run
        return None, None, f"{type(e).__name__}: {e}"
    rows = {d: (str(k), str(s).strip(), str(e2).strip())
            for d, k, s, e2 in zip(df["date"], df["kind"], df["start"], df["end"])}
    return rows, breaks, ""


def _clock(text):
    return int(text[:2]) * 60 + int(text[3:5])


def _day_window_of(day, special):
    row = (special or {}).get(day)
    base_from = dc.DAY_FROM.hour * 60 + dc.DAY_FROM.minute
    base_to = dc.DAY_TO.hour * 60 + dc.DAY_TO.minute
    if row and row[1] and row[2]:
        start = min(base_from, _clock(row[1]))
        end = min(23 * 60 + 59, max(base_to, _clock(row[2]) + 30))
    else:
        start, end = base_from, base_to
    return (datetime.combine(day, dtime(start // 60, start % 60)),
            datetime.combine(day, dtime(end // 60, end % 60)))


def _session_hours_of(day, special, breaks):
    row = (special or {}).get(day)
    if row and row[1] and row[2]:
        brk = (breaks or {}).get(day)
        return (_clock(row[1]), _clock(row[2]), brk[0] if brk else None, brk[1] if brk else None)
    return None


def session_hours(day, folder=None, special=None, breaks=None):
    """None on an ordinary day; on a special day with times (start minute, end minute exclusive, break_start,
    break_end) — the values dhan_store.day_row takes as hours."""
    if special is None and breaks is None:
        special, breaks, _ = _special_info(folder)
    return _session_hours_of(day, special, breaks)


def _special_target(day, special):
    row = (special or {}).get(day)
    if row and (not row[1] or not row[2]):
        raise DhanUpdateError(
            f"{day} is a special session ({row[0]}), but NSE's times are missing in manual_special_sessions.csv: "
            "nothing is written.")


def update(folder=None, root=None, target=None, dry_run=False, speed=dc.SPEED, refetch=False, env_dir=None,
           client=None, now=None, get=None, log=print):
    """The daily Dhan update (see the module doc). Returns {"stats", "exit"}: exit 0 done, 1 some stock-days failed,
    3 stopped by a token / plan answer. Raises DhanUpdateError (2), Busy (4), StopAnswer (3) before any write."""
    if not 0 < speed <= dc.MAX_SPEED:
        raise DhanUpdateError(f"--speed must be more than 0 and at most {dc.MAX_SPEED}")
    env = dc.read_env(env_dir)
    fl.begin(log, {k: env[k] for k in fl.FOLDER_KEYS if env.get(k)})   # the F&O list (P257): folder keys only
    folder = folder or config.equity_data_dir(env)
    check_folder("--folder", folder)
    root = root or ds.out_dir(folder)
    check_folder("--root", root)
    now = now_ist(now)
    special, breaks, special_err = _special_info(folder)
    log(f"Dhan equity update {'DRY RUN (no Dhan call, nothing written)' if dry_run else ''} started "
        f"{now:%Y-%m-%d %H:%M:%S} IST; folder {folder}; root {root}; settings from "
        f"{'the repo' if env_dir is None else env_dir} (values never shown)")
    if special_err:
        log(f"Special sessions list not read ({special_err}): ordinary hours.")
    check_locks(folder, root, env, log)
    target = sm.as_date(target) if target else bhav_days(folder)
    _special_target(target, special)
    win = _day_window_of(target, special)
    hours = _session_hours_of(target, special, breaks)
    universe, ucounts = universe_of(folder, target, log)
    try:
        frame, scrip_path, how = dsc.get_master(ds.reference_dir(root), now.date(), write=not dry_run, get=get,
                                                log=log)
    except dsc.ScripError as e:
        raise DhanUpdateError(str(e))
    matches = dsc.match(universe, frame)
    by_sid = {u["security_id"]: u for u in universe}
    n_match = {k: sum(1 for x in matches if x["match"] == k) for k in (dsc.ISIN, dsc.NOT_IN_DHAN, dsc.AMBIGUOUS)}
    stored = {x["security_id"] for x in matches if target in ds.stored_dates(root, x["security_id"])}
    to_call = [x for x in matches if x["match"] == dsc.ISIN and (refetch or x["security_id"] not in stored)]
    log(f"Target day {target} {target:%a}: universe {len(universe):,} stocks (bhavcopy EQ/BE/BZ rows "
        f"{ucounts['bhav_rows']:,}; left out: {ucounts['not_stock']:,} not STOCK (ETF / rights), "
        f"{ucounts['unknown_isin']:,} ISIN unknown to the master); matched {n_match[dsc.ISIN]:,}, NOT_IN_DHAN "
        f"{n_match[dsc.NOT_IN_DHAN]:,}, AMBIGUOUS {n_match[dsc.AMBIGUOUS]:,}; already stored {len(stored):,}; "
        f"calls to make {len(to_call):,} (scrip master {how}: {scrip_path})")
    amb = [f"{x['symbol']} ({x['dhan_id']})" for x in matches if x["match"] == dsc.AMBIGUOUS]
    if amb:
        log("AMBIGUOUS (not called): " + ", ".join(amb[:30]) + (" ..." if len(amb) > 30 else ""))
    if dry_run:
        nid = [x["symbol"] for x in matches if x["match"] == dsc.NOT_IN_DHAN]
        if nid:
            log("NOT_IN_DHAN: " + ", ".join(nid[:30]) + (" ..." if len(nid) > 30 else ""))
        log(f"DRY RUN done: 0 Dhan calls, nothing written; a real run makes about {len(to_call):,} calls "
            f"(~{len(to_call) / speed / 60:.0f} min at {speed:g} req/s)")
        return {"dry_run": True, "exit": 0, "stats": {"universe": len(universe), "matched": n_match[dsc.ISIN],
                                                      "not_in_dhan": n_match[dsc.NOT_IN_DHAN],
                                                      "ambiguous": n_match[dsc.AMBIGUOUS],
                                                      "already_stored": len(stored), "calls_planned": len(to_call)}}
    token, why = dc.token_ok(env, now)
    del env
    if client is None:
        if not token:
            raise StopAnswer(why)
        client = dc.DhanEquityClient(token)
    del token
    lock = RunLock(ds.lock_path(root)).acquire("dhan_equity.py update")
    db = None
    try:
        os.makedirs(ds.reference_dir(root), exist_ok=True)
        ids_path = free_name(os.path.join(ds.reference_dir(root), f"dhan_ids_{target.isoformat()}.csv"))
        sm.write_csv(pd.DataFrame(matches, columns=dsc.ID_COLUMNS), ids_path)
        log(f"ids written: {ids_path}")
        db = ds.Progress(root)
        aborted = db.mark_aborted()
        if aborted:
            log(f"Marked ABORTED (left 'running' by a stopped process): {', '.join(aborted)}")
        run_id = f"{now:%Y%m%d-%H%M%S}"
        run_id = db.start(run_id, "update", target.isoformat(), f"{now:%Y-%m-%d %H:%M:%S}")
        stats = run_days(root, target, matches, by_sid, stored, refetch, client, speed, db, run_id, log,
                         window=win, hours=hours)
        status = "STOPPED" if stats["stop"] else "DONE"
        db.end(run_id, status, f"{datetime.now(mp.IST):%Y-%m-%d %H:%M:%S}",
               ";".join(f"{k}={v}" for k, v in stats.items() if not isinstance(v, (dict, list))))
    finally:
        if db:
            db.close()
        lock.release()
    stats.update(universe=len(universe), not_stock=ucounts["not_stock"], unknown_isin=ucounts["unknown_isin"],
                 matched=n_match[dsc.ISIN], not_in_dhan=n_match[dsc.NOT_IN_DHAN], ambiguous=n_match[dsc.AMBIGUOUS],
                 already_stored=len(stored) if not refetch else 0, target=target.isoformat(),
                 fo_missing=fl.missing_text())
    for line in end_lines(stats):
        log(line)
    code = 3 if stats["stop"] else (1 if stats["failed"] else 0)
    return {"dry_run": False, "exit": code, "stats": stats}


def run_days(root, target, matches, by_sid, stored, refetch, client, speed, db, run_id, log, window=None, hours=None):
    if window is None:
        window = day_window(target)
    limiter = CountingLimiter(speed)
    st = {"fetched": 0, "empty": 0, "failed": 0, "not_in_dhan_rows": 0, "skipped": 0, "calls": 0, "n429": 0,
          "replaced_bars": 0, "labels": {}, "failed_list": [], "stop": "", "seconds": 0.0}
    calls_before = getattr(client, "calls", 0)
    t0 = time.monotonic()
    stamp = f"{datetime.now(mp.IST):%Y%m%d-%H%M%S}"
    done = 0
    for x in matches:
        sid = x["security_id"]
        u = by_sid[sid]
        info = {**x, "date": target}
        when = f"{datetime.now(mp.IST):%Y-%m-%d %H:%M:%S}"
        base = {"security_id": sid, "date": target.isoformat(), "dhan_id": x["dhan_id"], "run_id": run_id,
                "fetched_at": when, "tries": 0, "bars": 0, "seconds": 0.0, "error": ""}
        if x["match"] == dsc.AMBIGUOUS:
            db.day({**base, "status": "AMBIGUOUS"})
            continue
        if sid in stored and not refetch:
            st["skipped"] += 1
            db.day({**base, "status": "SKIPPED"})
            continue
        if x["match"] == dsc.NOT_IN_DHAN:
            row = ds.day_row(ds.empty_minutes(), info, u["bhav"], when, run_id, hours=hours)
            st["replaced_bars"] += ds.write_day(root, sid, target, ds.empty_minutes(), row, refetch, stamp)
            st["not_in_dhan_rows"] += 1
            db.day({**base, "status": "NOT_IN_DHAN"})
            continue
        c0 = time.monotonic()
        try:
            candles = fetch_chunk(client, limiter, x["dhan_id"], *window, "minute")
        except AuthStop as e:
            st["stop"] = str(e)
            db.day({**base, "status": "FAILED", "error": f"STOP: {e}"[:300]})
            log(f"STOP: Dhan refused the token or the plan at {x['symbol']} ({e}); no further calls. Stock-days "
                "stored so far are kept; run the same command again after a new token.")
            break
        except StopJob:
            st["stop"] = "stopped"
            log("Stopped; run the same command again to continue (stored days are skipped).")
            break
        except ChunkFailed as e:
            st["failed"] += 1
            st["failed_list"].append(f"{x['symbol']} ({sid}, Dhan {x['dhan_id']}): {e}"[:200])
            db.day({**base, "status": "FAILED", "error": str(e)[:300], "seconds": round(time.monotonic() - c0, 2)})
            continue
        frame = ds.minute_frame(candles) if candles else ds.empty_minutes()
        frame = frame[frame["ts"].dt.date == target] if len(frame) else frame
        row = ds.day_row(frame, info, u["bhav"], when, run_id, hours=hours)
        st["replaced_bars"] += ds.write_day(root, sid, target, frame, row, refetch, stamp)
        for lab in row["check"].split("|"):
            st["labels"][lab] = st["labels"].get(lab, 0) + 1
        if len(frame):
            st["fetched"] += 1
        else:
            st["empty"] += 1
        db.day({**base, "status": "DONE" if len(frame) else "EMPTY", "bars": int(len(frame)),
                "seconds": round(time.monotonic() - c0, 2)})
        done += 1
        if done % PROGRESS_EVERY == 0:
            log(f"  {done:,} stocks fetched ({time.monotonic() - t0:,.0f} s, rate {limiter.rate:g} req/s, "
                f"429s {limiter.n429})")
    st["calls"] = getattr(client, "calls", 0) - calls_before
    st["n429"] = limiter.n429
    st["seconds"] = round(time.monotonic() - t0, 1)
    return st


def day_window(day, folder=None):
    """(start datetime, end datetime) of day's Dhan request window: 09:00-16:00 as today on an ordinary day; on a
    special-session day with times, min(09:00, start) to max(16:00, end + 30 minutes), at most 23:59."""
    special, _, _ = _special_info(folder)
    return _day_window_of(day, special)


def end_lines(s):
    out = [f"Target day {s['target']}: universe {s['universe']:,} stocks (left out: {s['not_stock']:,} not STOCK, "
           f"{s['unknown_isin']:,} ISIN unknown), matched {s['matched']:,}, NOT_IN_DHAN {s['not_in_dhan']:,}, "
           f"AMBIGUOUS {s['ambiguous']:,}, already stored {s['skipped']:,}",
           f"Fetched {s['fetched']:,} stocks with bars, empty {s['empty']:,} (0 bars), failed {s['failed']:,}, "
           f"NOT_IN_DHAN rows written {s['not_in_dhan_rows']:,}; calls {s['calls']:,}, 429s {s['n429']:,}, "
           f"{s['seconds']:,.0f} seconds",
           "Labels: " + (", ".join(f"{k} {v:,}" for k, v in sorted(s["labels"].items())) or "none")]
    if s.get("fo_missing"):
        out.append(s["fo_missing"])
    if s["replaced_bars"]:
        out.append(f"Old bars replaced (--refetch, archived first; or left without a row by a stopped run): "
                   f"{s['replaced_bars']:,}")
    if s["failed_list"]:
        out.append(f"Failed ({len(s['failed_list'])}, run the same command again to retry them):")
        out += [f"  {f}" for f in s["failed_list"][:30]]
    if s["stop"]:
        out.append(f"STOPPED: {s['stop']}")
    return out


# ---- compare (read only) ----

def session(df, hours=None):
    if not len(df):
        return df
    a, b, bs, be = ds.hours_bounds(hours)
    mins = df["ts"].dt.hour * 60 + df["ts"].dt.minute
    keep = (mins >= a) & (mins < b)
    if bs is not None:
        keep &= ~((mins >= bs) & (mins < be))
    return df[keep].sort_values("ts", kind="stable")


def pct(a, b):
    return ds.pct(a, b)


def stats_of(s):
    if not len(s):
        return None
    return {"high": float(s["high"].max()), "low": float(s["low"].min()), "last": float(s["close"].iloc[-1]),
            "volume": float(s["volume"].sum())}


def rows_on(base, day, sids=None):
    """{sid: days row} of the stocks with a days.parquet row on day under base/<sid>/."""
    out = {}
    if not os.path.isdir(base):
        return out
    for sid in sorted(os.listdir(base)):
        p = os.path.join(base, sid, ds.DAYS_FILE)
        if not os.path.isfile(p):
            continue
        d = pq.read_table(p).to_pandas()
        d["date"] = [sm.as_date(x) for x in d["date"]]
        hit = d[d["date"] == day]
        if len(hit):
            out[sid] = hit.iloc[0].to_dict()
    return out


def compare_one(sid, day, root, folder, drow, krow, bhav, hours=None):
    dm = session(ds.load_minute_dhan(sid, day, day, root), hours) if drow is not None else ds.empty_minutes()
    try:
        km = session(ms.load_minute(sid, day, day, prices="raw", folder=folder), hours) if krow is not None \
            else ds.empty_minutes()
    except ms.NoMinuteData:
        km = ds.empty_minutes()
    key_d = set(dm["ts"].dt.strftime("%H:%M")) if len(dm) else set()
    key_k = set(km["ts"].dt.strftime("%H:%M")) if len(km) else set()
    # the traded view (P247): Dhan sends a zero-volume fill bar for every minute without a trade; count only bars with
    # volume > 0 in that source, and compare closes only on minutes traded in both
    trd_d = set(dm[ds.traded_mask(dm)]["ts"].dt.strftime("%H:%M")) if len(dm) else set()
    trd_k = set(km[ds.traded_mask(km)]["ts"].dt.strftime("%H:%M")) if len(km) else set()
    r = {c: np.nan for c in COMPARE_COLUMNS}
    src = drow if drow is not None else krow
    r.update(security_id=sid, symbol=src.get("symbol", ""), series=src.get("series", ""), dhan_bars=len(dm),
             kite_bars=len(km), both_bars=len(key_d & key_k), only_dhan=len(key_d - key_k),
             only_kite=len(key_k - key_d), dhan_traded=len(trd_d), kite_traded=len(trd_k),
             both_traded=len(trd_d & trd_k), only_dhan_traded=len(trd_d - trd_k), only_kite_traded=len(trd_k - trd_d),
             fill_bars=int(ds.fill_mask(dm).sum()), dhan_check=(drow or {}).get("check", ""))
    if trd_d & trd_k:
        a = dm.assign(k=dm["ts"].dt.strftime("%H:%M"))
        b = km.assign(k=km["ts"].dt.strftime("%H:%M"))
        j = a.merge(b, on="k", suffixes=("_d", "_k"))
        j = j[j["k"].isin(trd_d & trd_k)]
        dc_ = [abs(x / y - 1) * 100 for x, y in zip(j["close_d"], j["close_k"]) if y]
        if dc_:
            r.update(dclose_max_pct=round(max(dc_), 4), dclose_median_pct=round(statistics.median(dc_), 4))
    sd, sk = stats_of(dm), stats_of(km)
    for f in ("high", "low", "last", "volume"):
        r[f"bhav_{f}"] = bhav.get(f, np.nan) if bhav else np.nan
    if sd:
        r["dhan_last"] = sd["last"]
        for f in ("high", "low", "last", "volume"):
            r[f"dhan_{f}_vs_bhav_pct"] = pct(sd[f], r[f"bhav_{f}"])
    if sk:
        r["kite_last"] = sk["last"]
        for f in ("high", "low", "last", "volume"):
            r[f"kite_{f}_vs_bhav_pct"] = pct(sk[f], r[f"bhav_{f}"])
    if sd and sk:
        r.update(dlast_pct=pct(sd["last"], sk["last"]), dhigh_pct=pct(sd["high"], sk["high"]),
                 dlow_pct=pct(sd["low"], sk["low"]), dvolume_pct=pct(sd["volume"], sk["volume"]))
    flags = []
    if bool(sd) != bool(sk):
        flags.append("ONE_SOURCE")
    if sd and sk:
        if abs(r["dlast_pct"]) > LAST_LIMIT:
            flags.append("LAST_CLOSE")
        if abs(r["dhigh_pct"]) > HIGHLOW_LIMIT or abs(r["dlow_pct"]) > HIGHLOW_LIMIT:
            flags.append("HIGH_LOW")
        if not pd.isna(r["dvolume_pct"]) and abs(r["dvolume_pct"]) > VOLUME_LIMIT:
            flags.append("VOLUME")
        if abs(r["dhan_traded"] - r["kite_traded"]) > BARS_LIMIT:
            flags.append("BARS")
    r["flags"] = "|".join(flags)
    return r


def compare(folder=None, day=None, root=None, out=None, env_dir=None, now=None, log=print):
    """Dhan vs Kite vs bhavcopy for one day (read only, flag only). Writes days.csv, flags.csv, summary.md into a new
    folder (default <folder>/analysis/dhan_vs_kite_<day>, never overwritten: _b, _c ...)."""
    env = dc.read_env(env_dir)
    folder = folder or config.equity_data_dir(env)
    check_folder("--folder", folder)
    root = root or ds.out_dir(folder)
    check_folder("--root", root)
    day = sm.as_date(day)
    special, breaks, special_err = _special_info(folder)
    busy = [p for p in (ds.lock_path(root), mp.lock_path(folder)) if held(p)]
    log(f"Dhan vs Kite compare for {day} {day:%a}: folder {folder}; root {root}; locks held {len(busy)}")
    if special_err:
        log(f"Special sessions list not read ({special_err}): ordinary hours.")
    if busy:
        raise Busy(f"a writer holds {'; '.join(busy)}: compare after it ends (it reads those stores)")
    _special_target(day, special)
    hours = _session_hours_of(day, special, breaks)
    out = out or os.path.join(folder, "analysis", f"dhan_vs_kite_{day.isoformat()}")
    check_folder("--out", out)
    if os.path.exists(out) and (not os.path.isdir(out) or os.listdir(out)):
        out = free_name(out)
    d_rows = rows_on(ds.data_dir(root), day)
    k_rows = rows_on(ms.data_dir(folder), day)
    bhav = {}
    try:
        owner = sm.load_master(folder)["isin_owner"]
        for r in bhav_rows(folder, day).itertuples():
            sid = owner.get(r.isin)
            if sid and sid not in bhav:
                bhav[sid] = {f: getattr(r, f) for f in ("high", "low", "last", "volume")}
    except sm.SecurityMasterError as e:
        log(f"note: no bhavcopy comparison ({e})")
    rows = [compare_one(sid, day, root, folder, d_rows.get(sid), k_rows.get(sid), bhav.get(sid), hours)
            for sid in sorted(set(d_rows) | set(k_rows))]
    df = pd.DataFrame(rows, columns=COMPARE_COLUMNS)
    os.makedirs(out, exist_ok=True)
    sm.write_csv(df, os.path.join(out, "days.csv"))
    flagged = df[df["flags"].astype(str) != ""]
    sm.write_csv(flagged, os.path.join(out, "flags.csv"))
    text = summary_text(day, df, flagged, root, folder)
    sm.write_text(os.path.join(out, "summary.md"), text)
    log(text)
    log(f"written: {out} (days.csv, flags.csv, summary.md)")
    return {"out": out, "rows": len(df), "flagged": len(flagged)}


def summary_text(day, df, flagged, root, folder):
    both = df[(df["dhan_bars"] > 0) & (df["kite_bars"] > 0)]
    lines = [f"# Dhan vs Kite, {day} {day:%a} (read only, flag only)", "",
             f"Dhan store {root}; Kite store {mp.out_dir(folder)}.", "",
             f"- stocks with a row in either store: {len(df):,}",
             f"- with minutes in both: {len(both):,}; only Dhan: {int(((df['dhan_bars'] > 0) & (df['kite_bars'] == 0)).sum()):,}; "
             f"only Kite: {int(((df['kite_bars'] > 0) & (df['dhan_bars'] == 0)).sum()):,}; "
             f"neither: {int(((df['kite_bars'] == 0) & (df['dhan_bars'] == 0)).sum()):,}",
             f"- stocks with 0 flags: {len(df) - len(flagged):,}; with a flag: {len(flagged):,}"]
    for f in FLAGS:
        lines.append(f"  - {f}: {int(df['flags'].astype(str).str.split('|').apply(lambda x: f in x).sum()):,}")
    lines += ["", "## All bars (every stored session bar, Dhan's zero-volume fill bars included)", "",
              f"- stocks whose bars differ by > {BARS_LIMIT}: "
              f"{int(((both['dhan_bars'] - both['kite_bars']).abs() > BARS_LIMIT).sum()):,} (of {len(both):,} in both)",
              f"- stocks with Dhan fill bars (volume 0, open = high = low = close): {int((df['fill_bars'] > 0).sum()):,}; "
              f"fill bars in all: {int(df['fill_bars'].fillna(0).sum()):,}",
              f"- stocks with only_dhan > 0: {int((both['only_dhan'] > 0).sum()):,}; only_kite > 0: "
              f"{int((both['only_kite'] > 0).sum()):,}",
              "", "## Traded bars (volume > 0 in that source; the BARS flag and Δ close use these)", "",
              f"- stocks whose traded bars differ by > {BARS_LIMIT} (BARS flag): "
              f"{int(((both['dhan_traded'] - both['kite_traded']).abs() > BARS_LIMIT).sum()):,}",
              f"- stocks with only_dhan_traded > 0: {int((both['only_dhan_traded'] > 0).sum()):,}; only_kite_traded > 0: "
              f"{int((both['only_kite_traded'] > 0).sum()):,}"]
    if len(both) and both["dclose_max_pct"].notna().any():
        lines.append(f"- median of the per-stock median Δ close per minute (minutes traded in both): "
                     f"{both['dclose_median_pct'].median():.4f} %; largest Δ close per minute "
                     f"{both['dclose_max_pct'].max():.4f} %")
    lines += ["", f"Limits: |Δ last close| > {LAST_LIMIT} %, |Δ high| or |Δ low| > {HIGHLOW_LIMIT} %, "
                  f"|Δ volume| > {VOLUME_LIMIT} %, traded bars differ by > {BARS_LIMIT}, a day in one source only.", "",
              f"## The {WORST} worst rows (by largest Δ close per minute traded in both, then |Δ last close|)", ""]
    worst = df.assign(_a=df["dclose_max_pct"].fillna(-1), _b=df["dlast_pct"].abs().fillna(-1)) \
        .sort_values(["_a", "_b"], ascending=False).head(WORST)
    cols = ["symbol", "security_id", "dhan_bars", "kite_bars", "dhan_traded", "kite_traded", "fill_bars",
            "dclose_max_pct", "dlast_pct", "dhigh_pct", "dlow_pct", "dvolume_pct", "flags"]
    lines.append("| " + " | ".join(cols) + " |")
    lines.append("|" + "---|" * len(cols))
    for r in worst.itertuples():
        lines.append("| " + " | ".join("" if pd.isna(getattr(r, c)) else str(getattr(r, c)) for c in cols) + " |")
    return "\n".join(lines) + "\n"
