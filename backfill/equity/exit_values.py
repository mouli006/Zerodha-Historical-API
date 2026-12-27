"""Exit values: the hand-made list of what one held share is worth after the stock's last day, its readers and
check (docs/dev/exit_values.md). Read only; nothing here writes a file (the CLI only prints).

    <folder>/NSE_CM_bhav/reference/manual_exit_values.csv   the data copy (wins when it exists)
    <repo>/reference/manual_exit_values.csv                  the backup in the repo (used otherwise)

A stock that has left NSE needs a value in a backtest. The rule: a holder who really got value gets the last NSE
close; no value or no proof = zero. Columns: security_id, last_date (YYYY-MM-DD, the stock's last trading day),
symbol, value (LAST_CLOSE or ZERO), why (the reason or source, never blank)."""
import argparse
import math
import os
import sys

import pandas as pd

import config
from backfill.cm_bhav import store_dir
from backfill.equity import exits
from backfill.equity import security_master as sm
from backfill.locks import held

FILE = "manual_exit_values.csv"
COLUMNS = ["security_id", "last_date", "symbol", "value", "why"]
VALUES = ("LAST_CLOSE", "ZERO")
STORE, REFERENCE = "NSE_CM_bhav", "reference"
REPO_COPY = os.path.join(config.BASE_DIR, "reference", FILE)
# The value by exit reason when the stock is not in the list.
RULE_VALUES = {
    "MERGER": "LAST_CLOSE",
    "VOLUNTARY_DELISTING": "LAST_CLOSE",
    "MOVED_TO_SME": "LAST_CLOSE",
    "RELISTED": "LAST_CLOSE",
    "LIQUIDATION": "ZERO",
    "COMPULSORY_DELISTING": "ZERO",
    "SUSPENDED": "ZERO",
    "UNKNOWN": "ZERO",
}
VALUE_COLUMNS = ["security_id", "symbol", "last_date", "last_close", "reason", "value", "price", "source", "why"]
NEW_REASONS = ("SUSPENDED", "UNKNOWN")


class ExitValuesError(Exception):
    """A bad or missing exit values file, or a refused check; the message names the file or reason."""


def data_copy(folder=None):
    return os.path.join(folder or config.equity_data_dir(), STORE, REFERENCE, FILE)


def path_of(folder=None):
    """The data copy when it exists, else the repo backup."""
    path = data_copy(folder)
    return path if os.path.isfile(path) else REPO_COPY


def load_exit_values(folder=None):
    """Every row of the list, sorted by security_id (last_date as datetime.date, the rest as text).
    ExitValuesError on a missing file or column, a bad date, a blank security_id, an unknown value, a blank why, or
    the same security_id twice. The file is read once per call."""
    path = path_of(folder)
    if not os.path.isfile(path):
        raise ExitValuesError(f"No {path}.")
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise ExitValuesError(f"{path}: missing column(s) {', '.join(missing)}")
    df = df[COLUMNS].apply(lambda s: s.str.strip())
    rows, seen = [], {}
    for i, r in enumerate(df.itertuples(index=False), 2):   # line 1 is the header
        where = f"{path} line {i}"
        if not r.security_id:
            raise ExitValuesError(f"{where}: blank security_id")
        try:
            d = sm.as_date(r.last_date)
        except ValueError:
            raise ExitValuesError(f"{where}: bad last_date {r.last_date!r} (use YYYY-MM-DD)") from None
        if r.value not in VALUES:
            raise ExitValuesError(f"{where}: unknown value {r.value!r} (one of {', '.join(VALUES)})")
        if not r.why:
            raise ExitValuesError(f"{where}: blank why")
        if r.security_id in seen:
            raise ExitValuesError(f"{where}: {r.security_id} listed twice (first at line {seen[r.security_id]})")
        seen[r.security_id] = i
        rows.append({"security_id": r.security_id, "last_date": d, "symbol": r.symbol, "value": r.value,
                     "why": r.why})
    out = pd.DataFrame(rows, columns=COLUMNS)
    return out.sort_values("security_id", kind="stable").reset_index(drop=True)


# ---- what a backtest calls ----

def _price(value, last_close, security_id):
    if value == "ZERO":
        return 0.0
    if value != "LAST_CLOSE":
        raise ExitValuesError(f"{security_id}: value {value!r} has no price rule")
    try:
        p = float(last_close)
    except (TypeError, ValueError):
        raise ExitValuesError(f"{security_id}: last_close {last_close!r} cannot be made for LAST_CLOSE") from None
    if not math.isfinite(p) or p <= 0:
        raise ExitValuesError(f"{security_id}: last_close {last_close!r} is not finite and > 0 for LAST_CLOSE")
    return p


def _decide(row, table):
    """The answer dict for one exit row (a dict of the built exit list), using the loaded list `table`."""
    sid = row["security_id"]
    last_date = sm.as_date(row["last_date"])
    raw = row["last_close"]
    out = {"security_id": sid, "symbol": row["last_symbol"], "last_date": last_date, "last_close": raw,
           "reason": row["reason"], "value": None, "price": None, "source": None, "why": None}
    kind = row["instrument_kind"]
    if kind != "STOCK":
        out.update(value="NOT_APPLICABLE", price=None, source="rule", why=f"instrument_kind {kind}")
        return out
    hit = table[table["security_id"] == sid]
    if not hit.empty:
        r = hit.iloc[0]
        ld = sm.as_date(r["last_date"])
        if ld != last_date:
            raise ExitValuesError(f"{sid}: list last_date {ld} differs from exit list last_date {last_date} "
                                  f"(the stock traded again, so the decision is old)")
        value = r["value"]
        if value not in VALUES:
            raise ExitValuesError(f"{sid}: unknown value {value!r} in {FILE}")
        out.update(value=value, source="list", why=r["why"])
    else:
        reason = row["reason"]
        if reason not in RULE_VALUES:
            raise ExitValuesError(f"{sid} ({row['last_symbol']}): reason {reason!r} has no rule; "
                                  f"add the stock to {FILE}")
        out.update(value=RULE_VALUES[reason], source="rule", why=f"rule: {reason}")
    out["price"] = _price(out["value"], raw, sid)
    return out


def exit_value(security_id, folder=None, table=None):
    """What one held share is worth after the stock's last day. None when the stock is not in the built exit list
    (it still trades, or stopped at most 60 trading days ago). Else a dict: security_id, symbol, last_date,
    last_close (raw), reason, value, price, source, why. Unknown security_id -> KeyError; exits.NotBuilt passes
    through unchanged. `table` = a frame from load_exit_values, so a loop does not read the file again."""
    x = exits.load_exits(folder)
    if security_id not in x["status_by"]:
        raise KeyError(f"unknown security_id {security_id}")
    row = x["exit_by"].get(security_id)
    if row is None:
        return None
    t = load_exit_values(folder) if table is None else table
    return _decide(row, t)


def exit_values(folder=None):
    """One row per STOCK of the exit list with the same fields as exit_value's dict, sorted by security_id; reads
    the list once. An empty exit list gives an empty frame with the columns."""
    x = exits.load_exits(folder)
    table = load_exit_values(folder)
    rows = []
    for sid in sorted(x["exit_by"]):
        row = x["exit_by"][sid]
        if row["instrument_kind"] != "STOCK":
            continue
        rows.append(_decide(row, table))
    return pd.DataFrame(rows, columns=VALUE_COLUMNS)


# ---- the check ----

def _ascii(value):
    return str(value).encode("ascii", "replace").decode("ascii")


def _text(value):
    return value if isinstance(value, str) else ""


def _num_text(value):
    try:
        f = float(value)
    except (TypeError, ValueError):
        return "nan"
    if math.isnan(f):
        return "nan"
    if math.isinf(f):
        return "inf" if f > 0 else "-inf"
    return f"{f:g}"


def check(folder=None):
    """Read-only check of the list against the built exit list. Returns {wrong, new, lines}; raises
    ExitValuesError when refused (lock held, list missing or bad); exits.NotBuilt passes through unchanged."""
    folder = folder or config.equity_data_dir()
    lock = os.path.join(exits.out_dir(folder), ".lock")
    if held(lock):
        raise ExitValuesError(f"an exit list build (exits.py) holds {lock}; run check after it ends.")
    table = load_exit_values(folder)
    x = exits.load_exits(folder)
    status_by, exit_by = x["status_by"], x["exit_by"]
    wrong, new, wrong_sids = [], [], set()

    def add_wrong(entry, kind, reason):
        w = dict(entry)
        w.update(kind=kind, reason=reason)
        wrong.append(w)
        wrong_sids.add(entry["security_id"])

    for r in table.itertuples(index=False):
        sid = r.security_id
        entry = {"security_id": sid, "symbol": r.symbol, "last_date": r.last_date, "value": r.value, "why": r.why}
        if sid not in status_by:
            add_wrong(entry, "UNKNOWN_STOCK", f"unknown security_id {sid}")
            continue
        e = exit_by.get(sid)
        if e is None:
            add_wrong(entry, "NOT_IN_EXIT_LIST", f"{sid} is not in the exit list")
            continue
        if e["instrument_kind"] != "STOCK":
            add_wrong(entry, "NOT_STOCK", f"{sid} is {e['instrument_kind']}, not STOCK")
            continue
        names = {s.strip().upper() for s in (_text(e["last_symbol"]) + "|" + _text(e["symbols"])).split("|")}
        if r.symbol.upper() not in names - {""}:
            add_wrong(entry, "SYMBOL_DIFFERS", f"the exit list calls {sid} {e['last_symbol']}")
            continue
        edate = sm.as_date(e["last_date"])
        if r.last_date != edate:
            add_wrong(entry, "DATE_DIFFERS",
                      f"list last_date {r.last_date} differs from exit list last_date {edate}")
            continue
        try:
            _decide(e, table)
        except ExitValuesError as err:
            add_wrong(entry, "NO_PRICE", str(err))

    results = {}
    for sid in sorted(exit_by):
        e = exit_by[sid]
        if e["instrument_kind"] != "STOCK" or sid in wrong_sids:
            continue
        try:
            results[sid] = _decide(e, table)
        except ExitValuesError as err:
            entry = {"security_id": sid, "symbol": e["last_symbol"], "last_date": sm.as_date(e["last_date"]),
                     "value": "", "why": ""}
            add_wrong(entry, "NO_PRICE", str(err))

    listed = set(str(s) for s in table["security_id"])
    for sid in sorted(exit_by):
        e = exit_by[sid]
        if e["instrument_kind"] != "STOCK" or sid in listed:
            continue
        reason = _text(e["reason"])
        note = _text(e["note"])
        if reason in NEW_REASONS or (reason == "RELISTED" and "capital reduction" in note.lower()):
            new.append({"symbol": _text(e["last_symbol"]), "security_id": sid,
                        "last_date": sm.as_date(e["last_date"]), "last_close": e["last_close"],
                        "reason": reason, "note": note})

    lines = []
    for w in wrong:
        lines.append(f"WRONG {_ascii(w['symbol'])} {_ascii(w['security_id'])} {_ascii(w['last_date'])}: "
                     f"{_ascii(w['reason'])}")
    for n in new:
        lines.append(f"NEW {_ascii(n['symbol'])} {n['security_id']} {n['last_date']} "
                     f"{_num_text(n['last_close'])} {_ascii(n['reason'])} {_ascii(n['note'])}")
    n_lc = sum(1 for r in results.values() if r["value"] == "LAST_CLOSE")
    n_zero = sum(1 for r in results.values() if r["value"] == "ZERO")
    n_list = sum(1 for r in results.values() if r["source"] == "list")
    status = "OK" if not wrong and not new else f"LOOK: {len(wrong)} wrong, {len(new)} new"
    lines.append(f"{status}; LAST_CLOSE {n_lc}, ZERO {n_zero}, from list {n_list}")
    return {"wrong": wrong, "new": new, "lines": lines}


def main(argv=None):
    p = argparse.ArgumentParser(description="Check the hand-made exit values list (read only).")
    sub = p.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="check manual_exit_values.csv against the built exit list")
    c.add_argument("--folder", help="data folder, default EQUITY_DATA_DIR, else KITE_DATA_DIR or ./data")
    args = p.parse_args(argv)
    if args.folder and not os.path.isabs(args.folder):
        p.error("--folder must be an absolute path")
    folder = args.folder or config.equity_data_dir()
    try:
        result = check(folder)
    except (ExitValuesError, exits.NotBuilt) as e:
        print(f"Not run: {_ascii(e)}", file=sys.stderr)
        return 2
    print("\n".join(result["lines"]))
    return 0 if not result["wrong"] and not result["new"] else 1


if __name__ == "__main__":
    sys.exit(main())
