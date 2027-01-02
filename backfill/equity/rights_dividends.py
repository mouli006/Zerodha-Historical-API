"""Rights issues and big dividends: the hand-made price list, NSE corporate-action readers and its check / propose
commands (docs/dev/rights_dividends.md). Read only; only `propose` writes, into a NEW file outside the data folder.

    <folder>/NSE_CM_bhav/reference/manual_rights_dividends.csv   the data copy (wins when it exists)
    <repo>/reference/manual_rights_dividends.csv                  the backup in the repo (used otherwise)

A rights issue or a big dividend lowers the price without changing the number of shares. Like a demerger the factor
is for prices only, never for volume, and it is kept out of adjustments/ (whose factors scale volume and feed the
Kite / ICICI / Dhan conversions). Columns: security_id, ex_date (YYYY-MM-DD, the stock's first trading day on or
after NSE's ex-date), symbol, kind (RIGHTS / DIVIDEND / IGNORE), factor, new_shares, old_shares, price, dividend,
prev_close, open, purpose, note."""
import argparse
import csv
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
from backfill.equity import demergers as dem
from backfill.equity import security_master as sm
from backfill.locks import held

FILE = "manual_rights_dividends.csv"
COLUMNS = ["security_id", "ex_date", "symbol", "kind", "factor", "new_shares", "old_shares", "price",
           "dividend", "prev_close", "open", "purpose", "note"]
KINDS = ("RIGHTS", "DIVIDEND", "IGNORE")
NUMERIC = ["factor", "new_shares", "old_shares", "price", "dividend", "prev_close", "open"]
STORE, REFERENCE = "NSE_CM_bhav", "reference"
REPO_COPY = os.path.join(config.BASE_DIR, "reference", FILE)

RIGHTS_MIN = 1.02
DIVIDEND_MIN = 0.05
MARKET_TOL = 0.10
FACTOR_TOL = 0.001
MOVE_WINDOW = 5

PART_SPLIT = re.compile(r"/(?!-)")
RIGHTS_RE = re.compile(r"\bRIGHTS?\b", re.I)
RATIO_RE = re.compile(r"(?<![\d.])(\d+)\s*:\s*(\d+)(?![\d.])")
PREM_RE = re.compile(r"(?:PREMIUM|PREM|PRM)\.?\s*[:\-]?\s*(?:OF\s+)?(?:(?:RS|RE|INR|RUPEES?)\.?\s*)?"
                     r"([\d][\d,]*(?:\.\d+)?)", re.I)
AT_PAR_RE = re.compile(r"\bAT\s+PAR\b", re.I)
NON_EQUITY_RE = re.compile(r"DEBENTURE|WARRANT|PREFERENCE|\bPREF\b|\bCCPS?\b|NCRPS|NCDS?", re.I)
DIVIDEND_RE = re.compile(r"DIVIDEND", re.I)
DIVIDEND_EXCLUDE_RE = re.compile(r"SPLI?T|SUB\s*-?\s*DIVISION|BONUS|RIGHTS?|CONSOLIDATION|BUY\s*-?\s*BACK|"
                                 r"INTEREST|RETURN\s+OF\s+CAPITAL", re.I)
DIVIDEND_AMOUNT_RE = re.compile(r"\b(?:RS|RE)\.?\s*[-:]?\s*([\d][\d,]*(?:\.\d+)?)", re.I)
FACE_LABEL_RE = re.compile(r"(?:split|consolidation)\s+Rs\s+([0-9]+(?:\.[0-9]+)?)\s*->\s*Rs\s+"
                           r"([0-9]+(?:\.[0-9]+)?)", re.I)


class RightsDividendsError(Exception):
    """A bad or missing rights / dividend list, or a refused check; the message names the file or reason."""


def data_copy(folder=None):
    return os.path.join(folder or config.equity_data_dir(), STORE, REFERENCE, FILE)


def path_of(folder=None):
    """The data copy when it exists, else the repo backup."""
    path = data_copy(folder)
    return path if os.path.isfile(path) else REPO_COPY


def load_list(folder=None):
    """Every row of the list, sorted by security_id and ex_date (ex_date as datetime.date, the numeric columns as
    float with NaN for blanks, the rest as text). RightsDividendsError with file and line on a missing file or
    column, a blank security_id, a bad date, an unknown kind, a bad number, a row that breaks its kind's rules, the
    same security_id + ex_date + kind twice, or an IGNORE row beside a RIGHTS / DIVIDEND row of the same day."""
    path = path_of(folder)
    if not os.path.isfile(path):
        raise RightsDividendsError(f"No {path}.")
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise RightsDividendsError(f"{path}: missing column(s) {', '.join(missing)}")
    df = df[COLUMNS].apply(lambda s: s.str.strip())
    rows, seen, by_day = [], {}, {}
    for i, r in enumerate(df.itertuples(index=False), 2):   # line 1 is the header
        where = f"{path} line {i}"
        if not r.security_id:
            raise RightsDividendsError(f"{where}: blank security_id")
        try:
            d = date.fromisoformat(r.ex_date)
        except ValueError:
            raise RightsDividendsError(f"{where}: bad ex_date {r.ex_date!r} (use YYYY-MM-DD)") from None
        if r.kind not in KINDS:
            raise RightsDividendsError(f"{where}: unknown kind {r.kind!r} (one of {', '.join(KINDS)})")
        vals = {}
        for c in NUMERIC:
            text = getattr(r, c)
            if text == "":
                vals[c] = math.nan
                continue
            try:
                v = float(text)
            except ValueError:
                raise RightsDividendsError(f"{where}: {c} {text!r} is not a number") from None
            if not math.isfinite(v):
                raise RightsDividendsError(f"{where}: {c} {text!r} is not finite")
            vals[c] = v

        def positive(col, why):
            text = getattr(r, col)
            if text == "":
                raise RightsDividendsError(f"{where}: {r.kind} needs {why}, got blank")
            v = vals[col]
            if not v > 0:
                raise RightsDividendsError(f"{where}: {r.kind} needs {why}, got {text!r}")

        if r.kind == "IGNORE":
            if r.factor:
                raise RightsDividendsError(f"{where}: IGNORE must leave factor blank, got {r.factor!r}")
            if not r.note:
                raise RightsDividendsError(f"{where}: IGNORE needs a note")
        else:
            if not r.factor:
                raise RightsDividendsError(f"{where}: {r.kind} needs a factor > 1")
            if not vals["factor"] > 1:
                raise RightsDividendsError(f"{where}: factor {r.factor!r} must be > 1")
            positive("prev_close", "a prev_close > 0")
            if r.kind == "RIGHTS":
                if r.dividend:
                    raise RightsDividendsError(f"{where}: RIGHTS must leave dividend blank, got {r.dividend!r}")
                positive("new_shares", "new_shares > 0")
                positive("old_shares", "old_shares > 0")
                positive("price", "price > 0")
            else:
                if r.new_shares:
                    raise RightsDividendsError(f"{where}: DIVIDEND must leave new_shares blank, got {r.new_shares!r}")
                if r.old_shares:
                    raise RightsDividendsError(f"{where}: DIVIDEND must leave old_shares blank, got {r.old_shares!r}")
                if r.price:
                    raise RightsDividendsError(f"{where}: DIVIDEND must leave price blank, got {r.price!r}")
                positive("dividend", "dividend > 0")

        key = (r.security_id, d, r.kind)
        if key in seen:
            raise RightsDividendsError(f"{where}: {r.security_id} on {d} {r.kind} listed twice "
                                       f"(first at line {seen[key]})")
        day_key = (r.security_id, d)
        if r.kind == "IGNORE":
            other = by_day.get(day_key)
            if other and other[0] != "IGNORE":
                raise RightsDividendsError(f"{where}: IGNORE row beside a {other[0]} row of "
                                           f"{r.security_id} on {d} (line {other[1]})")
        else:
            other = by_day.get(day_key)
            if other and other[0] == "IGNORE":
                raise RightsDividendsError(f"{where}: {r.kind} row beside an IGNORE row of "
                                           f"{r.security_id} on {d} (line {other[1]})")
        seen[key] = i
        by_day.setdefault(day_key, (r.kind, i))
        row = {"security_id": r.security_id, "ex_date": d, "symbol": r.symbol, "kind": r.kind}
        for c in NUMERIC:
            row[c] = vals[c]
        row.update(purpose=r.purpose, note=r.note)
        rows.append(row)
    out = pd.DataFrame(rows, columns=COLUMNS)
    for c in NUMERIC:
        out[c] = out[c].astype(float)
    return out.sort_values(["security_id", "ex_date"], kind="stable").reset_index(drop=True)


# ---- the two formulas ----

def rights_factor(close, new_shares, old_shares, price):
    """close / ((old_shares * close + new_shares * price) / (old_shares + new_shares)); None when price >= close."""
    try:
        close, new_shares, old_shares, price = (float(x) for x in (close, new_shares, old_shares, price))
    except (TypeError, ValueError):
        return None
    if not all(math.isfinite(x) for x in (close, new_shares, old_shares, price)):
        return None
    if price >= close or close <= 0 or old_shares <= 0 or new_shares < 0 or price < 0:
        return None
    if old_shares + new_shares <= 0:
        return None
    return close / ((old_shares * close + new_shares * price) / (old_shares + new_shares))


def dividend_factor(close, dividend):
    """close / (close - dividend); None when dividend <= 0 or dividend >= close."""
    try:
        close, dividend = float(close), float(dividend)
    except (TypeError, ValueError):
        return None
    if not (math.isfinite(close) and math.isfinite(dividend)):
        return None
    if close <= 0 or dividend <= 0 or dividend >= close:
        return None
    return close / (close - dividend)


# ---- what a backtest calls ----

def price_factor(security_id, day, folder=None, table=None):
    """Product of the RIGHTS / DIVIDEND factors of this stock with ex_date > day; 1.0 without one. A price of day
    divided by it is on today's scale."""
    t = load_list(folder) if table is None else table
    day = sm.as_date(day)
    fac = [float(f) for sid, ex, kind, f in zip(t["security_id"], t["ex_date"], t["kind"], t["factor"])
           if sid == security_id and kind != "IGNORE" and ex > day and math.isfinite(float(f))]
    return float(math.prod(fac))


def adjusted_prices(security_id, start=None, end=None, folder=None):
    """demergers.adjusted_prices() rows with adj_open/high/low/close also divided by the rights / dividend factor
    of the row's day and adj_prev_close by the factor of the day before, plus rights_dividend_factor. adj_volume,
    demerger_factor, look_back_start and every raw column stay unchanged. Empty history: empty frame. Unknown
    security_id -> KeyError."""
    df = dem.adjusted_prices(security_id, start, end, folder)
    table = load_list(folder)
    if df.empty:
        return df
    sub = table[table["security_id"] == security_id]
    fac = [(ex, float(f)) for ex, kind, f in zip(sub["ex_date"], sub["kind"], sub["factor"])
           if kind != "IGNORE" and math.isfinite(float(f))]
    days = [sm.as_date(d) for d in df["date"]]
    if not fac:
        df["rights_dividend_factor"] = 1.0
        return df
    f = np.array([math.prod(fx for ex, fx in fac if ex > d) for d in days], dtype=float)
    fb = np.array([math.prod(fx for ex, fx in fac if ex > d - timedelta(days=1)) for d in days], dtype=float)
    for c in ("open", "high", "low", "close"):
        df[f"adj_{c}"] = df[f"adj_{c}"] / f
    df["adj_prev_close"] = df["adj_prev_close"] / fb
    df["rights_dividend_factor"] = f
    return df


# ---- NSE's corporate-action text ----

def _rights_entries(text):
    """[('ok', new, old, premium) | ('unreadable', reason, always)], one per part that names rights."""
    out = []
    for part in PART_SPLIT.split(text or ""):
        if not RIGHTS_RE.search(part):
            continue
        if NON_EQUITY_RE.search(part):
            out.append(("unreadable", "debenture / warrant / preference shares", True))
            continue
        rm = RATIO_RE.search(part)
        if not rm:
            out.append(("unreadable", "no ratio", False))
            continue
        new, old = int(rm.group(1)), int(rm.group(2))
        if new <= 0 or old <= 0:
            out.append(("unreadable", "bad ratio", False))
            continue
        if AT_PAR_RE.search(part):
            prem = 0.0
        else:
            pm = PREM_RE.search(part)
            if not pm:
                out.append(("unreadable", "no premium", False))
                continue
            try:
                prem = float(pm.group(1).replace(",", ""))
            except ValueError:
                out.append(("unreadable", "no premium", False))
                continue
            if not math.isfinite(prem) or prem < 0:
                out.append(("unreadable", "bad premium", False))
                continue
        out.append(("ok", new, old, prem))
    return out


def _dividend_amount(text):
    """Sum of every amount after Rs / Re in the parts that name a dividend, else None."""
    total, found = 0.0, False
    for part in PART_SPLIT.split(text or ""):
        if DIVIDEND_EXCLUDE_RE.search(part) or not DIVIDEND_RE.search(part):
            continue
        found = True
        for amount in DIVIDEND_AMOUNT_RE.findall(part):
            try:
                v = float(amount.replace(",", ""))
            except ValueError:
                continue
            if math.isfinite(v) and v > 0:
                total += v
    return total if found else None


def _parse_face(text):
    s = str(text if text is not None else "").strip().replace(",", "")
    if not s:
        return None
    try:
        v = float(s)
    except ValueError:
        return None
    return v if math.isfinite(v) and v > 0 else None


def _face_values(folder):
    """{(SYMBOL, EXDATE text upper, PURPOSE upper): FACE VALUE text} from adjustments/input/*.csv (first wins, as in
    read_corp_actions)."""
    path = os.path.join(adj.out_dir(folder), adj.INPUT)
    if not os.path.isdir(path):
        return {}
    out, seen = {}, set()
    for name in sorted(n for n in os.listdir(path) if n.lower().endswith(".csv")):
        df = pd.read_csv(os.path.join(path, name), dtype=str, keep_default_na=False, encoding="utf-8-sig")
        keys = {adj.header_key(c): c for c in df.columns}
        if not all(k in keys for k in ("SYMBOL", "PURPOSE", "EXDATE")):
            continue
        sym = df[keys["SYMBOL"]].str.strip().str.upper()
        purpose = df[keys["PURPOSE"]].map(lambda s: " ".join(str(s).split()))
        exd = df[keys["EXDATE"]].str.strip()
        face = df[keys["FACEVALUE"]].astype(str).str.strip() if "FACEVALUE" in keys else \
            pd.Series([""] * len(df), index=df.index)
        for s, p, e, fv in zip(sym, purpose, exd, face):
            key = (s, e.upper(), p.upper())
            if key in seen:
                continue
            seen.add(key)
            out[key] = fv
    return out


def _face_on_day(applied_events, sid, day):
    """X of the first applied event of this stock after day whose ratio_label holds a split or consolidation."""
    for ex, label in applied_events.get(sid, []):
        if ex <= day:
            continue
        m = FACE_LABEL_RE.search(label or "")
        if m:
            try:
                x = float(m.group(1))
            except ValueError:
                continue
            if math.isfinite(x) and x > 0:
                return x
    return None


# ---- analysis of NSE's corporate actions ----

def _read_context(folder):
    m = sm.load_master(folder)
    adj.load_factors(folder)
    events = adj.read_built(folder)
    ca = adj.read_corp_actions(folder)
    x, days = adj.price_rows(folder, m, adj.KINDS)
    face_map = _face_values(folder)
    splits, applied_events = {}, {}
    for r in events.itertuples():
        if str(r.applied).strip().upper() != "Y":
            continue
        try:
            d = sm.as_date(r.ex_date)
        except (TypeError, ValueError):
            continue
        applied_events.setdefault(r.security_id, []).append((d, str(r.ratio_label or "")))
        try:
            sf = float(r.factor)
        except (TypeError, ValueError):
            sf = math.nan
        if math.isfinite(sf) and sf > 0:
            splits[(r.security_id, d)] = sf
    for sid in applied_events:
        applied_events[sid].sort(key=lambda t: t[0])
    groups = x.groupby("security_id", sort=False).indices
    return {
        "m": m, "events": events, "ca": ca, "x": x, "days": days, "face_map": face_map,
        "splits": splits, "applied_events": applied_events, "groups": groups,
        "dates": x["date"].to_numpy(),
        "di_all": np.asarray(x["di"], dtype="int64"),
        "opens": pd.to_numeric(x["open"], errors="coerce").to_numpy(dtype=float),
        "prevs": pd.to_numeric(x["close_prev_day"], errors="coerce").to_numpy(dtype=float),
        "closes": pd.to_numeric(x["close"], errors="coerce").to_numpy(dtype=float),
    }


def _stock_rows(ctx, cache, sid):
    groups = ctx["groups"]
    if sid not in groups:
        return None
    if sid not in cache:
        pos = np.asarray(groups[sid], dtype="int64")
        cache[sid] = (pos, ctx["di_all"][pos])
    return cache[sid]


def _candidate(kind, sid, symbol, ca_ex, day, pc, op, cl, split, factor, market, fits, purpose,
               new_shares=None, old_shares=None, price=None, dividend=None):
    return {
        "security_id": sid, "symbol": symbol, "ex_date": day, "day": day, "ca_ex_date": ca_ex,
        "kind": kind, "factor": float(factor),
        "close": float(pc), "prev_close": float(pc), "open": float(op), "close_day": cl,
        "split": float(split), "market": float(market), "fits": bool(fits),
        "note": "fits" if fits else "LOOK BY HAND",
        "new_shares": new_shares, "old_shares": old_shares, "price": price, "dividend": dividend,
        "purpose": purpose or "",
    }


def _unreadable(sid, symbol, ca_ex, day, kind, reason, market, always, purpose=""):
    return {
        "security_id": sid, "symbol": symbol, "ex_date": day, "day": day, "ca_ex_date": ca_ex,
        "kind": kind, "reason": reason, "market": float(market), "always": bool(always),
        "purpose": purpose or "",
    }


def _analyse(ctx, folder):
    m, ca, days = ctx["m"], ctx["ca"], ctx["days"]
    dates, splits = ctx["dates"], ctx["splits"]
    opens, prevs, closes = ctx["opens"], ctx["prevs"], ctx["closes"]
    applied_events, face_map = ctx["applied_events"], ctx["face_map"]
    series_set = set(m["info"]["series"])
    cache = {}

    keys, coming_raw = {}, {}

    for r in ca.itertuples():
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
        if sid is None or m["kind"].get(sid) not in adj.KINDS:
            continue

        if ex > days[-1]:
            text_key = r.purpose.upper()
            rent = _rights_entries(r.purpose)
            if rent:
                ck = (sid, ex, "RIGHTS")
                c = coming_raw.setdefault(ck, {"security_id": sid, "symbol": r.symbol, "ex_date": ex, "day": ex,
                                               "kind": "RIGHTS", "purposes": [], "texts": set()})
                if text_key not in c["texts"]:
                    c["texts"].add(text_key)
                    c["purposes"].append(r.purpose)
            damt = _dividend_amount(r.purpose)
            if damt is not None and damt > 0:
                ck = (sid, ex, "DIVIDEND")
                c = coming_raw.setdefault(ck, {"security_id": sid, "symbol": r.symbol, "ex_date": ex, "day": ex,
                                               "kind": "DIVIDEND", "purposes": [], "texts": set(), "amount": 0.0})
                if text_key not in c["texts"]:
                    c["texts"].add(text_key)
                    c["purposes"].append(r.purpose)
                    c["amount"] += damt
            continue

        sr = _stock_rows(ctx, cache, sid)
        if sr is None:
            continue
        pos_arr, di_arr = sr
        target = bisect_left(days, ex)
        k = int(np.searchsorted(di_arr, target, side="left"))
        if k >= len(di_arr) or int(di_arr[k]) - target > MOVE_WINDOW:
            continue
        pos = int(pos_arr[k])
        day = sm.as_date(dates[pos])
        pc, op, cl = prevs[pos], opens[pos], closes[pos]
        if not (math.isfinite(pc) and pc > 0 and math.isfinite(op) and op > 0):
            continue
        split = splits.get((sid, day), 1.0)
        if not (math.isfinite(split) and split > 0):
            split = 1.0
        key = (sid, day)
        info = keys.get(key)
        if info is None:
            adj_close = pc / split
            info = {"security_id": sid, "symbol": r.symbol, "day": day, "ca_ex_date": ex,
                    "pc": float(pc), "op": float(op), "cl": float(cl) if math.isfinite(cl) else None,
                    "split": float(split), "adj_close": float(adj_close), "market": float(adj_close / op),
                    "texts": set(), "rights_parts": [], "rights_purposes": [],
                    "div_texts": {}, "div_purposes": []}
            keys[key] = info
        elif not info["symbol"] and r.symbol:
            info["symbol"] = r.symbol
        text_key = r.purpose.upper()
        if text_key in info["texts"]:
            continue
        info["texts"].add(text_key)

        rent = _rights_entries(r.purpose)
        if rent:
            info["rights_purposes"].append(r.purpose)
            face_key = (r.symbol.strip().upper(), r.ex_date_text.strip().upper(), r.purpose.upper())
            for entry in rent:
                info["rights_parts"].append((entry, face_key, r.purpose))
        damt = _dividend_amount(r.purpose)
        if damt is not None and damt > 0:
            info["div_purposes"].append(r.purpose)
            info["div_texts"][r.purpose] = damt

    candidates, unreadable = [], []
    for key in sorted(keys, key=lambda k: (keys[k]["day"], k[0])):
        info = keys[key]
        sid, day = key
        symbol, pc, op, split = info["symbol"], info["pc"], info["op"], info["split"]
        adj_close, market = info["adj_close"], info["market"]
        ca_ex = info["ca_ex_date"]

        readable = []
        for entry, face_key, purpose in info["rights_parts"]:
            if entry[0] == "unreadable":
                _, reason, always = entry
                unreadable.append(_unreadable(sid, symbol, ca_ex, day, "RIGHTS", reason, market, always, purpose))
                continue
            _, new, old, prem = entry
            face = _face_on_day(applied_events, sid, day)
            if face is None:
                face = _parse_face(face_map.get(face_key, ""))
            if face is None:
                unreadable.append(_unreadable(sid, symbol, ca_ex, day, "RIGHTS",
                                               "face value missing or not a number > 0", market, False, purpose))
                continue
            price = prem + face
            factor = rights_factor(adj_close, new, old, price)
            if factor is None:
                unreadable.append(_unreadable(sid, symbol, ca_ex, day, "RIGHTS", "price not below close",
                                               market, False, purpose))
                continue
            readable.append((factor, new, old, price))
        chosen = next((x for x in readable if x[0] > RIGHTS_MIN), None)
        if chosen is not None:
            factor, new, old, price = chosen
            fits = bool(abs(market / factor - 1) <= MARKET_TOL)
            candidates.append(_candidate("RIGHTS", sid, symbol, ca_ex, day, pc, op, info["cl"], split, factor,
                                         market, fits, " / ".join(info["rights_purposes"]),
                                         new_shares=new, old_shares=old, price=price))

        div_total = sum(info["div_texts"].values())
        if info["div_texts"] and div_total > 0:
            purpose = " / ".join(info["div_purposes"])
            if split != 1.0:
                if div_total / adj_close >= DIVIDEND_MIN:
                    unreadable.append(_unreadable(sid, symbol, ca_ex, day, "DIVIDEND", "split on the same day",
                                                   market, False, purpose))
            elif div_total >= adj_close:
                unreadable.append(_unreadable(sid, symbol, ca_ex, day, "DIVIDEND", "dividend >= close",
                                               market, False, purpose))
            elif div_total / adj_close >= DIVIDEND_MIN:
                factor = dividend_factor(adj_close, div_total)
                if factor is not None:
                    fits = bool(abs(market / factor - 1) <= MARKET_TOL)
                    candidates.append(_candidate("DIVIDEND", sid, symbol, ca_ex, day, pc, op, info["cl"], split,
                                                 factor, market, fits, purpose, dividend=div_total))

    div_market = 1.0 / (1.0 - DIVIDEND_MIN)
    kept, seen_u = [], set()
    for u in unreadable:
        if u["always"]:
            ok = True
        elif u["kind"] == "RIGHTS":
            ok = math.isfinite(u["market"]) and u["market"] > RIGHTS_MIN
        else:
            ok = math.isfinite(u["market"]) and u["market"] > div_market
        if not ok:
            continue
        uk = (u["security_id"], u["day"], u["kind"], u["reason"])
        if uk in seen_u:
            continue
        seen_u.add(uk)
        kept.append(u)

    coming = []
    for ck, c in coming_raw.items():
        sid, ex, kind = ck
        sr = _stock_rows(ctx, cache, sid)
        if sr is None:
            continue
        pos_arr = sr[0]
        if not len(pos_arr):
            continue
        last_close = closes[int(pos_arr[-1])]
        if kind == "RIGHTS":
            coming.append({"security_id": sid, "symbol": c["symbol"], "ex_date": ex, "day": ex, "kind": "RIGHTS",
                           "purpose": " / ".join(c["purposes"])})
        elif math.isfinite(last_close) and last_close > 0 and c["amount"] / last_close >= DIVIDEND_MIN:
            coming.append({"security_id": sid, "symbol": c["symbol"], "ex_date": ex, "day": ex,
                           "kind": "DIVIDEND", "purpose": " / ".join(c["purposes"]),
                           "dividend": float(c["amount"]), "last_close": float(last_close),
                           "ratio": float(c["amount"] / last_close)})

    candidates.sort(key=lambda z: (z["day"], z["security_id"], z["kind"]))
    kept.sort(key=lambda z: (z["day"], z["security_id"], z["kind"], z["reason"]))
    coming.sort(key=lambda z: (z["ex_date"], z["security_id"] or "", z["kind"]))
    return {"candidates": candidates, "unreadable": kept, "coming": coming}


def candidates(folder=None):
    """Read-only: (candidates, unreadable) from NSE's corporate actions. A candidate is one per stock, day and kind:
    every RIGHTS with rights_factor > RIGHTS_MIN and every DIVIDEND with dividend / close >= DIVIDEND_MIN."""
    folder = folder or config.equity_data_dir()
    try:
        ctx = _read_context(folder)
    except (adj.AdjustmentError, sm.SecurityMasterError) as e:
        raise RightsDividendsError(str(e)) from None
    res = _analyse(ctx, folder)
    return res["candidates"], res["unreadable"]


# ---- the check ----

def _ascii(value):
    return str(value).encode("ascii", "replace").decode("ascii")


def check(folder=None):
    """Read-only check of the list against the bhavcopy, security master, events.csv and corporate actions. Returns
    {wrong, new, unreadable, coming, lines}; raises RightsDividendsError when the check is refused (lock held, list
    missing or bad, master / factors not built, bad input)."""
    folder = folder or config.equity_data_dir()
    for lock, what in ((os.path.join(store_dir(folder), ".lock"), "a bhavcopy download (cm_bhav.py)"),
                       (os.path.join(sm.out_dir(folder), ".lock"), "a security master build (security_master.py)")):
        if held(lock):
            raise RightsDividendsError(f"{what} holds {lock}; run check after it ends.")
    table = load_list(folder)
    try:
        ctx = _read_context(folder)
    except (adj.AdjustmentError, sm.SecurityMasterError) as e:
        raise RightsDividendsError(str(e)) from None
    res = _analyse(ctx, folder)

    m, days, splits = ctx["m"], ctx["days"], ctx["splits"]
    prevs, opens = ctx["prevs"], ctx["opens"]
    cache = {}

    listed_all = {(r.security_id, r.ex_date) for r in table.itertuples()}
    listed_kind = {(r.security_id, r.ex_date, r.kind) for r in table.itertuples() if r.kind != "IGNORE"}
    ignore_set = {(r.security_id, r.ex_date) for r in table.itertuples() if r.kind == "IGNORE"}
    wrong = []

    def bad(entry, code, reason, **extra):
        w = dict(entry)
        w.update(kind=code, reason=reason, **extra)
        wrong.append(w)

    for r in table.itertuples():
        if r.kind == "IGNORE":
            continue
        sid, ex = r.security_id, r.ex_date
        entry = {"security_id": sid, "symbol": r.symbol, "ex_date": ex, "list_kind": r.kind}
        if sid not in m["kind"]:
            bad(entry, "UNKNOWN_STOCK", f"unknown security_id {sid}")
            continue
        sr = _stock_rows(ctx, cache, sid)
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
        if not (math.isfinite(float(r.prev_close)) and abs(float(r.prev_close) / pc - 1) <= FACTOR_TOL):
            bad(entry, "PREV_CLOSE_MISMATCH",
                f"prev_close {r.prev_close:g} differs from the stored close before {pc:g}",
                prev_close=float(r.prev_close), stored_close=float(pc))
            continue
        split = splits.get((sid, ex), 1.0)
        if not (math.isfinite(split) and split > 0):
            split = 1.0
        adj_close = pc / split
        if r.kind == "RIGHTS":
            expected = rights_factor(adj_close, r.new_shares, r.old_shares, r.price)
        else:
            expected = dividend_factor(adj_close, r.dividend)
        if expected is None or not math.isfinite(expected) or expected <= 0 or \
                abs(float(r.factor) / expected - 1) > FACTOR_TOL:
            reason = (f"factor {r.factor:g} differs from the formula "
                      + (f"{expected:.6f}" if expected is not None else
                         "no factor (price or dividend not below close)"))
            bad(entry, "FACTOR_MISMATCH", reason, factor=float(r.factor), expected=expected, split=float(split))

    new, seen = [], set()
    for c in res["candidates"]:
        key = (c["security_id"], c["day"], c["kind"])
        if key in listed_kind or (c["security_id"], c["day"]) in ignore_set:
            continue
        if key in seen:
            continue
        seen.add(key)
        new.append(c)

    unreadable, seen_u = [], set()
    for u in res["unreadable"]:
        if (u["security_id"], u["day"]) in listed_all:
            continue
        uk = (u["security_id"], u["day"], u["kind"], u["reason"])
        if uk in seen_u:
            continue
        seen_u.add(uk)
        unreadable.append(u)

    coming = [c for c in res["coming"] if (c["security_id"], c["ex_date"]) not in listed_all]

    lines = []
    for w in wrong:
        lines.append(f"WRONG {_ascii(w['symbol'])} {_ascii(w['security_id'])} {w['ex_date']}: {_ascii(w['reason'])}")
    for n in new:
        look = "" if n["fits"] else " LOOK BY HAND"
        lines.append(f"NEW {_ascii(n['symbol'])} {_ascii(n['security_id'])} {n['day']} {n['kind']} "
                     f"close {n['close']:.4f} open {n['open']:.4f} factor {n['factor']:.6f} "
                     f"market {n['market']:.4f}{look} purpose {_ascii(n['purpose'])}")
    for u in unreadable:
        lines.append(f"UNREADABLE {_ascii(u['symbol'])} {_ascii(u['security_id'])} {u['day']} {u['kind']}: "
                     f"{_ascii(u['reason'])}")
    for c in coming:
        lines.append(f"COMING {c['ex_date']} {_ascii(c['symbol'] or '')} {_ascii(c['security_id'] or '')} "
                     f"{c['kind']}: {_ascii(c['purpose'])}")
    n_r = int((table["kind"] == "RIGHTS").sum())
    n_d = int((table["kind"] == "DIVIDEND").sum())
    n_i = int((table["kind"] == "IGNORE").sum())
    status = "OK" if not wrong and not new and not unreadable else \
        f"LOOK: {len(wrong)} wrong, {len(new)} new, {len(unreadable)} unreadable"
    lines.append(f"{status}; RIGHTS {n_r}, DIVIDEND {n_d}, IGNORE {n_i}")
    return {"wrong": wrong, "new": new, "unreadable": unreadable, "coming": coming, "lines": lines}


# ---- propose ----

def _cell(value):
    if value is None:
        return ""
    if isinstance(value, (int, np.integer)) and not isinstance(value, bool):
        return str(int(value))
    try:
        v = float(value)
    except (TypeError, ValueError):
        return str(value)
    if not math.isfinite(v):
        return ""
    if v.is_integer():
        return str(int(v))
    return f"{v:.12g}"


def _inside(path, folder):
    try:
        a = os.path.normcase(os.path.realpath(os.path.abspath(path)))
        b = os.path.normcase(os.path.realpath(os.path.abspath(folder)))
        return os.path.commonpath([a, b]) == b
    except ValueError:
        return False


def _write_proposal(path, cands):
    tmp = path + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8", newline="") as f:
            w = csv.writer(f, lineterminator="\n")
            w.writerow(COLUMNS)
            for c in cands:
                day = c["ex_date"]
                day_txt = day.isoformat() if hasattr(day, "isoformat") else str(day)
                w.writerow([
                    c["security_id"], day_txt, c["symbol"], c["kind"], f"{float(c['factor']):.6f}",
                    _cell(c.get("new_shares")), _cell(c.get("old_shares")), _cell(c.get("price")),
                    _cell(c.get("dividend")), _cell(c.get("prev_close")), _cell(c.get("open")),
                    c.get("purpose") or "", "fits" if c["fits"] else "LOOK BY HAND",
                ])
        if os.path.exists(path):
            raise FileExistsError(path)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def _propose(folder, out):
    if not os.path.isabs(out):
        print("Not run: --out must be an absolute path", file=sys.stderr)
        return 2
    if os.path.exists(out):
        print(f"Not run: {_ascii(out)} already exists", file=sys.stderr)
        return 2
    if _inside(out, folder):
        print(f"Not run: --out {_ascii(out)} lies inside the data folder {_ascii(folder)}", file=sys.stderr)
        return 2
    try:
        cands, unreadable = candidates(folder)
    except RightsDividendsError as e:
        print(f"Not run: {_ascii(e)}", file=sys.stderr)
        return 2
    try:
        _write_proposal(out, cands)
    except OSError as e:
        print(f"Not run: {_ascii(e)}", file=sys.stderr)
        return 2
    n_r = sum(1 for c in cands if c["kind"] == "RIGHTS")
    print(f"Wrote {_ascii(out)}: RIGHTS {n_r}, DIVIDEND {len(cands) - n_r}, unreadable {len(unreadable)}")
    for u in unreadable:
        print(f"UNREADABLE {_ascii(u['symbol'])} {_ascii(u['security_id'])} {u['day']} {u['kind']}: "
              f"{_ascii(u['reason'])}")
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(description="Check / propose the hand-made rights and dividend price list.")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="check manual_rights_dividends.csv against bhavcopy, master, events and "
                                     "corporate actions")
    c.add_argument("--folder", help="data folder, default EQUITY_DATA_DIR, else KITE_DATA_DIR or ./data")
    pr = sub.add_parser("propose", help="write NSE corporate-action candidates to a NEW CSV file")
    pr.add_argument("--out", required=True, help="new CSV file (absolute, outside the data folder)")
    pr.add_argument("--folder", help="data folder, default EQUITY_DATA_DIR, else KITE_DATA_DIR or ./data")
    args = p.parse_args(argv)
    if args.folder and not os.path.isabs(args.folder):
        p.error("--folder must be an absolute path")
    folder = args.folder or config.equity_data_dir()
    if args.cmd == "propose":
        return _propose(folder, args.out)
    try:
        result = check(folder)
    except RightsDividendsError as e:
        print(f"Not run: {_ascii(e)}", file=sys.stderr)
        return 2
    print("\n".join(result["lines"]))
    return 0 if not result["wrong"] and not result["new"] and not result["unreadable"] else 1


if __name__ == "__main__":
    sys.exit(main())
