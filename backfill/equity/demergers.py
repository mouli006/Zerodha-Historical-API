"""Demerger prices: the hand-made demerger list and its readers/check (docs/dev/demergers.md). Read only; nothing
here writes a file (the CLI only prints).

    <folder>/NSE_CM_bhav/reference/manual_demergers.csv   the data copy (wins when it exists)
    <repo>/reference/manual_demergers.csv                  the backup in the repo (used otherwise)

On a demerger day the price falls because a part of the company leaves it. A demerger does not change the number of
shares, so its factor is for prices only, never for volume; it is kept out of adjustments/ (whose factors also scale
volume and feed the Kite / ICICI / Dhan conversions). Columns: security_id, ex_date (YYYY-MM-DD, first trading day
without the demerged part), symbol, action (FACTOR or RESTART), factor, prev_close, open, evidence, purpose."""
import argparse
import math
import os
import re
import sys
from bisect import bisect_left
from datetime import date, timedelta

import numpy as np
import pandas as pd

import config
from backfill.cm_bhav import store_dir
from backfill.equity import adjustments as adj
from backfill.equity import security_master as sm
from backfill.locks import held

FILE = "manual_demergers.csv"
COLUMNS = ["security_id", "ex_date", "symbol", "action", "factor", "prev_close", "open", "evidence", "purpose"]
ACTIONS = ("FACTOR", "RESTART")
STORE, REFERENCE = "NSE_CM_bhav", "reference"
REPO_COPY = os.path.join(config.BASE_DIR, "reference", FILE)
FACTOR_TOL = 0.001       # a FACTOR row may differ from close_prev_day / open / split by at most 0.1%
MOVE_MIN = 0.02          # a new demerger: the price fell or rose by at least 2%
MOVE_WINDOW = 5          # trading days from the ex-date to the stock's first trading day on or after it
DEMERGER_RE = re.compile(r"DE[\s-]?MERGER|SPIN[\s-]?OFF|HIVE[\s-]?OFF|ARRANGEMENT|AMALGAMATION|RESTRUCTUR|\bSCHEME\b",
                         re.I)


class DemergersError(Exception):
    """A bad or missing demergers file, or a refused check; the message names the file or reason."""


def data_copy(folder=None):
    return os.path.join(folder or config.equity_data_dir(), STORE, REFERENCE, FILE)


def path_of(folder=None):
    """The data copy when it exists, else the repo backup."""
    path = data_copy(folder)
    return path if os.path.isfile(path) else REPO_COPY


def load_demergers(folder=None):
    """Every row of the list, sorted by security_id and ex_date (ex_date as datetime.date, factor as float with NaN
    for RESTART, the rest as text). DemergersError on a missing file or column, a bad date, a blank security_id, an
    unknown action, a bad FACTOR / RESTART factor, or the same security_id and ex_date twice."""
    path = path_of(folder)
    if not os.path.isfile(path):
        raise DemergersError(f"No {path}.")
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise DemergersError(f"{path}: missing column(s) {', '.join(missing)}")
    df = df[COLUMNS].apply(lambda s: s.str.strip())
    rows, seen = [], {}
    for i, r in enumerate(df.itertuples(index=False), 2):   # line 1 is the header
        where = f"{path} line {i}"
        if not r.security_id:
            raise DemergersError(f"{where}: blank security_id")
        try:
            d = date.fromisoformat(r.ex_date)
        except ValueError:
            raise DemergersError(f"{where}: bad ex_date {r.ex_date!r} (use YYYY-MM-DD)") from None
        if r.action not in ACTIONS:
            raise DemergersError(f"{where}: unknown action {r.action!r} (one of {', '.join(ACTIONS)})")
        if r.action == "FACTOR":
            if not r.factor:
                raise DemergersError(f"{where}: FACTOR needs a factor > 1")
            try:
                f = float(r.factor)
            except ValueError:
                raise DemergersError(f"{where}: FACTOR factor {r.factor!r} is not a number") from None
            if not math.isfinite(f):
                raise DemergersError(f"{where}: FACTOR factor {r.factor!r} is not finite")
            if not f > 1:
                raise DemergersError(f"{where}: FACTOR factor {r.factor!r} must be > 1")
        else:
            if r.factor:
                raise DemergersError(f"{where}: RESTART must leave factor blank, got {r.factor!r}")
            f = math.nan
        key = (r.security_id, d)
        if key in seen:
            raise DemergersError(f"{where}: {r.security_id} on {d} listed twice (first at line {seen[key]})")
        seen[key] = i
        rows.append({"security_id": r.security_id, "ex_date": d, "symbol": r.symbol, "action": r.action,
                     "factor": f, "prev_close": r.prev_close, "open": r.open, "evidence": r.evidence,
                     "purpose": r.purpose})
    out = pd.DataFrame(rows, columns=COLUMNS)
    out["factor"] = out["factor"].astype(float)
    return out.sort_values(["security_id", "ex_date"], kind="stable").reset_index(drop=True)


# ---- what a backtest calls ----

def demerger_factor(security_id, day, folder=None, table=None):
    """Product of the FACTOR rows of this stock with ex_date > day; 1.0 without one. A price of day divided by it
    is on today's scale."""
    t = load_demergers(folder) if table is None else table
    day = sm.as_date(day)
    sub = t[(t["security_id"] == security_id) & (t["action"] == "FACTOR")]
    return float(math.prod(float(f) for ex, f in zip(sub["ex_date"], sub["factor"]) if ex > day))


def look_back_start(security_id, day, folder=None, table=None):
    """The newest RESTART ex_date <= day of this stock, else None. Prices before it must not be compared with prices
    from it on."""
    t = load_demergers(folder) if table is None else table
    day = sm.as_date(day)
    sub = t[(t["security_id"] == security_id) & (t["action"] == "RESTART")]
    hit = [ex for ex in sub["ex_date"] if ex <= day]
    return max(hit) if hit else None


def adjusted_prices(security_id, start=None, end=None, folder=None):
    """adjustments.adjusted_history() rows with adj_open/high/low/close divided by the demerger factor of the row's
    day, adj_prev_close divided by the demerger factor of the day before, plus demerger_factor and look_back_start
    (per row). adj_volume and every raw column stay unchanged. Unknown security_id -> KeyError."""
    df = adj.adjusted_history(security_id, start, end, folder)
    table = load_demergers(folder)
    if df.empty:
        return df
    sub = table[table["security_id"] == security_id]
    fac = [(ex, float(f)) for ex, action, f in zip(sub["ex_date"], sub["action"], sub["factor"]) if action == "FACTOR"]
    rst = [ex for ex, action in zip(sub["ex_date"], sub["action"]) if action == "RESTART"]
    days = [sm.as_date(d) for d in df["date"]]
    f = np.array([math.prod(fx for ex, fx in fac if ex > d) for d in days], dtype=float)
    fb = np.array([math.prod(fx for ex, fx in fac if ex > d - timedelta(days=1)) for d in days], dtype=float)
    for c in ("open", "high", "low", "close"):
        df[f"adj_{c}"] = df[f"adj_{c}"] / f
    df["adj_prev_close"] = df["adj_prev_close"] / fb
    df["demerger_factor"] = f
    df["look_back_start"] = [max([ex for ex in rst if ex <= d], default=None) for d in days]
    return df


# ---- the check ----

def _ascii(value):
    return str(value).encode("ascii", "replace").decode("ascii")


def check(folder=None):
    """Read-only check of the list against the bhavcopy, security master, events.csv and corporate actions. Returns
    {wrong, new, coming, lines}; raises DemergersError when the check is refused (lock held, list missing or bad,
    master / factors not built, bad input)."""
    folder = folder or config.equity_data_dir()
    for lock, what in ((os.path.join(store_dir(folder), ".lock"), "a bhavcopy download (cm_bhav.py)"),
                       (os.path.join(sm.out_dir(folder), ".lock"), "a security master build (security_master.py)")):
        if held(lock):
            raise DemergersError(f"{what} holds {lock}; run check after it ends.")
    table = load_demergers(folder)
    try:
        m = sm.load_master(folder)
        adj.load_factors(folder)
        events = adj.read_built(folder)
        ca = adj.read_corp_actions(folder)
        x, days = adj.price_rows(folder, m, adj.KINDS)
    except (adj.AdjustmentError, sm.SecurityMasterError) as e:
        raise DemergersError(str(e)) from None

    splits = {}
    for r in events.itertuples():
        if str(r.applied).strip().upper() != "Y":
            continue
        try:
            d = sm.as_date(r.ex_date)
            sf = float(r.factor)
        except (TypeError, ValueError):
            continue
        if math.isfinite(sf) and sf > 0:
            splits[(r.security_id, d)] = sf

    groups = x.groupby("security_id", sort=False).indices
    dates = x["date"].to_numpy()
    di_all = np.asarray(x["di"], dtype="int64")
    opens = pd.to_numeric(x["open"], errors="coerce").to_numpy(dtype=float)
    prevs = pd.to_numeric(x["close_prev_day"], errors="coerce").to_numpy(dtype=float)
    closes = pd.to_numeric(x["close"], errors="coerce").to_numpy(dtype=float)
    rows_cache = {}

    def stock_rows(sid):
        if sid not in groups:
            return None
        if sid not in rows_cache:
            pos = np.asarray(groups[sid], dtype="int64")
            rows_cache[sid] = (pos, di_all[pos])
        return rows_cache[sid]

    listed = {(r.security_id, r.ex_date) for r in table.itertuples()}
    wrong = []

    def bad(entry, code, reason, **extra):
        w = dict(entry)
        w.update(kind=code, reason=reason, **extra)
        wrong.append(w)

    for r in table.itertuples():
        sid, ex = r.security_id, r.ex_date
        entry = {"security_id": sid, "symbol": r.symbol, "ex_date": ex, "action": r.action}
        if sid not in m["kind"]:
            bad(entry, "UNKNOWN_STOCK", f"unknown security_id {sid}")
            continue
        sr = stock_rows(sid)
        target = bisect_left(days, ex)
        pos = None
        if sr is not None and target < len(days) and days[target] == ex:
            pos_arr, di_arr = sr
            k = int(np.searchsorted(di_arr, target, side="left"))
            if k < len(di_arr) and int(di_arr[k]) == target:
                pos = int(pos_arr[k])
        if pos is None:
            bad(entry, "NOT_TRADING_DAY", f"{ex} is not a trading day of this stock")
            continue
        pc, op = prevs[pos], opens[pos]
        if not math.isfinite(pc) or pc <= 0:
            bad(entry, "NO_PREV_DAY", "no trading day before")
            continue
        if r.action == "FACTOR":
            split = splits.get((sid, ex), 1.0)
            if not math.isfinite(op) or op <= 0:
                bad(entry, "NO_OPEN", f"open {op!r} on {ex} cannot be checked")
                continue
            expected = pc / op / split
            if not (expected > 0) or abs(r.factor / expected - 1) > FACTOR_TOL:
                bad(entry, "FACTOR_MISMATCH",
                    f"factor {r.factor:g} differs from close_prev_day {pc:g} / open {op:g} / split {split:g} "
                    f"= {expected:.6f}", factor=r.factor, expected=expected, split=split)

    series_set = set(m["info"]["series"])
    seen, coming_seen = set(), set()
    new, coming = [], []
    for r in ca.itertuples():
        if not DEMERGER_RE.search(r.purpose or ""):
            continue
        try:
            ex = adj.parse_date(r.ex_date_text)
        except ValueError:
            continue
        if ex is None:
            continue
        if r.series and r.series not in series_set:
            continue
        sid = m["isin_owner"].get(r.isin) if r.isin else None
        sid = sid or sm.security_id_for(r.symbol, ex, folder) or \
            sm.security_id_for(r.symbol, ex - timedelta(days=7), folder)
        if ex > days[-1]:
            if sid is not None and (sid, ex) in listed:
                continue
            key = (sid or r.symbol, ex)
            if key not in coming_seen:
                coming_seen.add(key)
                coming.append({"symbol": r.symbol, "security_id": sid, "ex_date": ex, "day": ex,
                               "purpose": r.purpose})
            continue
        if sid is None or m["kind"].get(sid) not in adj.KINDS:
            continue
        if (sid, ex) in listed:
            continue
        sr = stock_rows(sid)
        if sr is None:
            continue
        pos_arr, di_arr = sr
        target = bisect_left(days, ex)
        k = int(np.searchsorted(di_arr, target, side="left"))
        if k >= len(di_arr) or int(di_arr[k]) - target > MOVE_WINDOW:
            continue
        pos = int(pos_arr[k])
        day = sm.as_date(dates[pos])
        if (sid, day) in listed or (sid, day) in seen:
            continue
        pc, op, cl = prevs[pos], opens[pos], closes[pos]
        if not (math.isfinite(pc) and pc > 0 and math.isfinite(op) and op > 0):
            continue
        split = splits.get((sid, day), 1.0)
        ratio = pc / op
        pct = abs(1.0 - split / ratio)
        if not math.isfinite(pct) or pct < MOVE_MIN:
            continue
        seen.add((sid, day))
        suggested = round(ratio / split, 4)
        new.append({"symbol": r.symbol, "security_id": sid, "day": day, "ex_date": ex,
                    "prev_close": float(pc), "open": float(op),
                    "close": float(cl) if math.isfinite(cl) else None, "percent": float(pct),
                    "factor": suggested, "suggested_factor": suggested, "purpose": r.purpose, "series": r.series})

    new.sort(key=lambda z: (z["day"], z["security_id"]))
    coming.sort(key=lambda z: (z["ex_date"], z["security_id"] or "", z["symbol"] or ""))
    lines = []
    for w in wrong:
        lines.append(f"WRONG {_ascii(w['symbol'])} {w['security_id']} {w['ex_date']}: {_ascii(w['reason'])}")
    for n in new:
        close_txt = f"{n['close']:.4f}" if n["close"] is not None else "nan"
        lines.append(f"NEW {_ascii(n['symbol'])} {n['security_id']} {n['day']} prev_close {n['prev_close']:.4f} "
                     f"open {n['open']:.4f} percent {n['percent'] * 100:.2f}% suggested_factor "
                     f"{n['suggested_factor']:.4f} close {close_txt} open {n['open']:.4f} "
                     f"purpose {_ascii(n['purpose'])}")
    for c in coming:
        lines.append(f"COMING {c['ex_date']} {_ascii(c['symbol'] or '')} {c['security_id'] or ''}: "
                     f"{_ascii(c['purpose'])}")
    n_factor = int((table["action"] == "FACTOR").sum())
    n_restart = int((table["action"] == "RESTART").sum())
    status = "OK" if not wrong and not new else f"LOOK: {len(wrong)} wrong, {len(new)} new"
    lines.append(f"{status}; FACTOR {n_factor}, RESTART {n_restart}")
    return {"wrong": wrong, "new": new, "coming": coming, "lines": lines}


def main(argv=None):
    p = argparse.ArgumentParser(description="Check the hand-made demerger price list (read only).")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="check manual_demergers.csv against bhavcopy, master, events and corporate actions")
    c.add_argument("--folder", help="data folder, default EQUITY_DATA_DIR, else KITE_DATA_DIR or ./data")
    args = p.parse_args(argv)
    if args.folder and not os.path.isabs(args.folder):
        p.error("--folder must be an absolute path")
    folder = args.folder or config.equity_data_dir()
    try:
        result = check(folder)
    except DemergersError as e:
        print(f"Not run: {_ascii(e)}", file=sys.stderr)
        return 2
    print("\n".join(result["lines"]))
    return 0 if not result["wrong"] and not result["new"] else 1


if __name__ == "__main__":
    sys.exit(main())
