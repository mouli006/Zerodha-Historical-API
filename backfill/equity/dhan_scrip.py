"""Dhan's scrip master (no token needed) and the match of our securities to Dhan SECURITY_IDs.

The detailed file is saved unchanged every day as <root>/reference/api-scrip-master-detailed_<IST date>.csv (a stock
Dhan drops overnight keeps yesterday's id: the COMPINFO lesson, P217); a file of the same day is reused, never
overwritten. NSE equity rows: EXCH_ID NSE and SEGMENT E. A stock is matched by its ISIN on the target day's bhavcopy
row (point in time); several Dhan ids for one ISIN are narrowed by the bhavcopy series, else AMBIGUOUS; no row is
NOT_IN_DHAN (never an error: COMPINFO, EDUCOMP, SKIL are not in Dhan at all). docs/dev/dhan_equity.md."""
import io
import os
import re

import pandas as pd
import requests

from backfill.equity import security_master as sm

SCRIP_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"
SCRIP_NAME = "api-scrip-master-detailed"
SCRIP_TIMEOUT = 120
NEEDED = ["EXCH_ID", "SEGMENT", "SECURITY_ID", "ISIN", "SERIES"]
ISIN, NOT_IN_DHAN, AMBIGUOUS = "ISIN", "NOT_IN_DHAN", "AMBIGUOUS"
ID_COLUMNS = ["security_id", "symbol", "series", "isin", "dhan_id", "match", "note"]
FILE_RE = re.compile(rf"^{SCRIP_NAME}_(\d{{4}}-\d{{2}}-\d{{2}})\.csv$")


class ScripError(Exception):
    pass


def saved_path(ref_dir, day):
    return os.path.join(ref_dir, f"{SCRIP_NAME}_{day.isoformat()}.csv")


def newest_saved(ref_dir):
    """The newest saved scrip master in ref_dir, or None."""
    if not os.path.isdir(ref_dir):
        return None
    names = sorted(n for n in os.listdir(ref_dir) if FILE_RE.match(n))
    return os.path.join(ref_dir, names[-1]) if names else None


def download(get=None):
    """The detailed scrip master's bytes (raises ScripError on any failure)."""
    get = get or requests.get
    try:
        r = get(SCRIP_URL, timeout=SCRIP_TIMEOUT)
    except requests.RequestException as e:
        raise ScripError(f"network error {type(e).__name__}") from None
    if r.status_code != 200 or not r.content:
        raise ScripError(f"HTTP {r.status_code}")
    return r.content


def read(source):
    """The scrip master (bytes or a path) as text columns; ScripError when a needed column is missing."""
    src = io.BytesIO(source) if isinstance(source, bytes) else source
    df = pd.read_csv(src, dtype=str, keep_default_na=False, low_memory=False)
    df.columns = [str(c).strip().lstrip("﻿").upper() for c in df.columns]
    missing = [c for c in NEEDED if c not in df.columns]
    if missing:
        raise ScripError(f"Dhan's scrip master has no column {', '.join(missing)}; its format may have changed.")
    return df


def nse_equity(df):
    """The NSE equity rows (EXCH_ID NSE, SEGMENT E), values stripped."""
    keep = (df["EXCH_ID"].str.strip().str.upper() == "NSE") & (df["SEGMENT"].str.strip().str.upper() == "E")
    out = df[keep].copy()
    for c in ("SECURITY_ID", "ISIN", "SERIES"):
        out[c] = out[c].str.strip().str.upper()
    return out


def get_master(ref_dir, today, write=True, get=None, log=print):
    """(NSE equity frame, path or label, note). A file saved today is reused; else download (saved unchanged when
    write); a failed download falls back to the newest saved file; none → ScripError."""
    path = saved_path(ref_dir, today)
    if os.path.isfile(path):
        log(f"scrip master: today's file already saved, reused: {path}")
        return nse_equity(read(path)), path, "reused"
    try:
        data = download(get)
    except ScripError as e:
        old = newest_saved(ref_dir)
        if not old:
            raise ScripError(f"Dhan's scrip master could not be downloaded ({e}) and none is saved in {ref_dir}.")
        log(f"scrip master: download failed ({e}), using {old}")
        return nse_equity(read(old)), old, "fallback"
    frame = nse_equity(read(data))
    if write:
        os.makedirs(ref_dir, exist_ok=True)
        def put(tmp):
            with open(tmp, "wb") as f:
                f.write(data)
        sm.write_atomic(path, put)
        log(f"scrip master: downloaded {len(data):,} bytes, saved {path} ({len(frame):,} NSE equity rows)")
        return frame, path, "downloaded"
    log(f"scrip master: downloaded {len(data):,} bytes into memory only (dry run; {len(frame):,} NSE equity rows)")
    return frame, "memory", "downloaded"


def match(universe, frame):
    """One ID_COLUMNS row per universe row (dicts with security_id, symbol, series, isin of the target day)."""
    by_isin = {isin: g for isin, g in frame.groupby("ISIN")} if len(frame) else {}
    out = []
    for u in universe:
        isin, series = str(u["isin"]).strip().upper(), str(u["series"]).strip().upper()
        g = by_isin.get(isin)
        row = {"security_id": u["security_id"], "symbol": u["symbol"], "series": series, "isin": isin,
               "dhan_id": "", "match": NOT_IN_DHAN, "note": ""}
        if g is not None:
            ids = sorted(set(g["SECURITY_ID"]))
            if len(ids) > 1:
                same = sorted(set(g.loc[g["SERIES"] == series, "SECURITY_ID"]))
                if len(same) == 1:
                    ids = same
                    row["note"] = f"{len(set(g['SECURITY_ID']))} Dhan ids for the ISIN; series {series} kept"
            if len(ids) == 1:
                row.update(dhan_id=ids[0], match=ISIN)
            else:
                row.update(dhan_id="|".join(ids), match=AMBIGUOUS)
        out.append(row)
    return out
