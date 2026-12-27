"""The special-sessions calendar: Muhurat sessions, budget weekends, special Saturdays and outage days, kept by hand in
manual_special_sessions.csv (docs/dev/special_sessions.md). Read only; nothing here writes a file.

    <folder>/NSE_CM_bhav/reference/manual_special_sessions.csv   the data copy (wins when it exists)
    <repo>/reference/manual_special_sessions.csv                  the backup in the repo (used otherwise)

Columns: date, weekday (Mon..Sun), kind (KINDS), start, end (HH:MM IST, blank until known), in_bhavcopy (yes / no),
evidence, note. Two optional columns at the end, break_start and break_end (HH:MM, blank = no break): the first minute
without trading and the first minute of trading again. cm_bhav.py --special asks NSE for the weekend dates
(weekend_dates)."""
import os
import re
from datetime import date
from datetime import time as dtime

import pandas as pd

import config

FILE = "manual_special_sessions.csv"
COLUMNS = ["date", "weekday", "kind", "start", "end", "in_bhavcopy", "evidence", "note"]
BREAK_COLUMNS = ["break_start", "break_end"]
KINDS = ("MUHURAT", "BUDGET_WEEKEND", "SPECIAL_SATURDAY", "OUTAGE")
WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
STORE, REFERENCE = "NSE_CM_bhav", "reference"   # the data copy sits next to manual_mergers.csv
REPO_COPY = os.path.join(config.BASE_DIR, "reference", FILE)
TIME_RE = re.compile(r"([01]\d|2[0-3]):[0-5]\d")


class SpecialSessionsError(Exception):
    """A bad or missing special-sessions file; the message names the file."""


def data_copy(folder=None):
    return os.path.join(folder or config.equity_data_dir(), STORE, REFERENCE, FILE)


def path_of(folder=None):
    """The data copy when it exists, else the repo backup."""
    path = data_copy(folder)
    return path if os.path.isfile(path) else REPO_COPY


def _minutes(value):
    return int(value[:2]) * 60 + int(value[3:5])


def _read(folder=None):
    """(the 8-column frame, {date: (break_start minute, break_end minute)}) reading the file once."""
    path = path_of(folder)
    if not os.path.isfile(path):
        raise SpecialSessionsError(f"No {path}.")
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df.columns = [c.strip().lower() for c in df.columns]
    missing = [c for c in COLUMNS if c not in df.columns]
    if missing:
        raise SpecialSessionsError(f"{path}: missing column(s) {', '.join(missing)}")
    has_break = any(c in df.columns for c in BREAK_COLUMNS)
    if has_break:
        for c in BREAK_COLUMNS:
            if c not in df.columns:
                df[c] = ""
        use = COLUMNS + BREAK_COLUMNS
    else:
        use = COLUMNS
    df = df[use].apply(lambda s: s.str.strip())
    days, breaks = [], {}
    for i, r in enumerate(df.itertuples(index=False), 2):   # line 1 is the header
        where = f"{path} line {i}"
        try:
            d = date.fromisoformat(r.date)
        except ValueError:
            raise SpecialSessionsError(f"{where}: bad date {r.date!r} (use YYYY-MM-DD)") from None
        if r.weekday != WEEKDAYS[d.weekday()]:
            raise SpecialSessionsError(f"{where}: {d} is a {WEEKDAYS[d.weekday()]}, not {r.weekday!r}")
        if r.kind not in KINDS:
            raise SpecialSessionsError(f"{where}: unknown kind {r.kind!r} (one of {', '.join(KINDS)})")
        for name in ("start", "end"):
            value = getattr(r, name)
            if value and not TIME_RE.fullmatch(value):
                raise SpecialSessionsError(f"{where}: bad {name} {value!r} (use HH:MM or leave blank)")
        if r.in_bhavcopy not in ("yes", "no"):
            raise SpecialSessionsError(f"{where}: in_bhavcopy must be yes or no, not {r.in_bhavcopy!r}")
        if has_break:
            bs, be = getattr(r, "break_start"), getattr(r, "break_end")
            for name, value in (("break_start", bs), ("break_end", be)):
                if value and not TIME_RE.fullmatch(value):
                    raise SpecialSessionsError(f"{where}: bad {name} {value!r} (use HH:MM or leave blank)")
            if bool(bs) != bool(be):
                raise SpecialSessionsError(f"{where}: only one of the two given (break_start / break_end)")
            if bs and be:
                if not r.start or not r.end:
                    raise SpecialSessionsError(f"{where}: break {bs}-{be} given without start / end")
                if not (_minutes(r.start) < _minutes(bs) < _minutes(be) < _minutes(r.end)):
                    raise SpecialSessionsError(
                        f"{where}: break {bs}-{be} must lie inside start {r.start} and end {r.end} "
                        "(start < break_start < break_end < end)")
                breaks[d] = (_minutes(bs), _minutes(be))
        days.append(d)
    df["date"] = days
    twice = sorted(df.loc[df["date"].duplicated(), "date"].unique())
    if twice:
        raise SpecialSessionsError(f"{path}: date(s) listed twice: {', '.join(map(str, twice))}")
    return df[COLUMNS].sort_values("date", kind="stable").reset_index(drop=True), breaks


def load_special_sessions(folder=None):
    """Every row of the file, sorted by date (date as datetime.date, the rest as text). SpecialSessionsError on a
    missing file or column, a bad date / weekday / kind / time / in_bhavcopy, a bad optional break, or a date listed
    twice."""
    return _read(folder)[0]


def load_breaks(folder=None):
    """{date: (break_start minute, break_end minute)} of the rows with a break (break_end exclusive, minutes of the
    day); {} when the file has no break columns."""
    return _read(folder)[1]


def session_times(day, folder=None):
    """None for an ordinary day, else (kind, start, end) of a special session with datetime.time, or None for a
    blank time."""
    day = date.fromisoformat(day) if isinstance(day, str) else day
    df = _read(folder)[0]
    hit = df.loc[df["date"] == day]
    if not len(hit):
        return None
    row = hit.iloc[0]
    parse = lambda s: dtime(int(s[:2]), int(s[3:5])) if s else None
    return str(row["kind"]), parse(row["start"]), parse(row["end"])


def session_kind(day, folder=None):
    """The kind of a special session on day (a date or YYYY-MM-DD), or None."""
    day = date.fromisoformat(day) if isinstance(day, str) else day
    df = load_special_sessions(folder)
    hit = df.loc[df["date"] == day, "kind"]
    return hit.iat[0] if len(hit) else None


def is_special(day, folder=None):
    return session_kind(day, folder) is not None


def weekend_dates(folder=None):
    """The Saturday / Sunday sessions in the file, oldest first (cm_bhav.py --special asks NSE for these)."""
    return [d for d in load_special_sessions(folder)["date"] if d.weekday() >= 5]
