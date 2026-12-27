"""#259 automatic expiry dates and the expiry banner (F&O side; no equity import, no network).

Why (P188): NIFTY's weekly expiry moved to Mon 9 Nov 2026 (Tue 10 Nov was a holiday). The card showed the date quietly,
nothing warned on Fri 6 Nov or Mon 9 Nov, and NIFTY 8 + 9 Nov were lost on Kite.

The next expiries come from the expiries_seen.csv of the LIVE stores (with_zero_volume, config.default_fno_folder(source,
True)), Kite and Dhan, or from today's live instrument list when a page already holds it (dashboard.LIVE / dhan.LIVE,
marked "live"). Nothing here calls Kite, Dhan, NSE or BSE, and nothing is written."""
import os
from datetime import timedelta

import config

from . import fno

INDEXES = ("NIFTY", "SENSEX")           # banner order: NIFTY first (rule 33)
SOURCES = ("kite", "dhan")
DAY_NAMES = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
COMPARE = 2                             # Kite and Dhan must agree on this many next expiries
SHOW = 3                                # nifty_daily.py --expiries lists this many


def fmt(d):
    return f"{d:%a %d %b}"


def live_store(source, env=None):
    """The source's live (with_zero_volume) store, the one every evening run updates."""
    return config.default_fno_folder(source, True, env)


def seen(folder, underlying, source):
    """Expiry dates in the store's expiries_seen.csv (or its saved dumps), sorted; [] when there is none."""
    try:
        return sorted(fno.read_expiries(folder, underlying, source))
    except Exception:   # a broken file never breaks a page
        return []


def upcoming(expiries, today, n=SHOW):
    return [e for e in sorted(set(expiries)) if e >= today][:n]


def usual_date(expiry, weekday):
    """The usual expiry weekday in the same Monday-Sunday week as expiry."""
    return expiry + timedelta(days=weekday - expiry.weekday())


def moved_reason(expiry, weekday):
    """"" when expiry is on the usual weekday, else e.g. "Mon 09 Nov: one day before the usual Tuesday (Tue 10 Nov),
    usually an exchange holiday." (there is no exchange holiday list in the code, hence "usually")."""
    if expiry.weekday() == weekday:
        return ""
    usual = usual_date(expiry, weekday)
    n = abs((usual - expiry).days)
    days = "one day" if n == 1 else f"{n} days"
    side = "before" if usual > expiry else "after"
    return (f"{fmt(expiry)}: {days} {side} the usual {DAY_NAMES[weekday]} ({fmt(usual)}), "
            f"usually an exchange holiday.")


def compare(underlying, kite, dhan, n=COMPARE):
    """"" when Kite and Dhan agree on the next n expiries (or one list is missing), else the warning."""
    k, d = list(kite)[:n], list(dhan)[:n]
    if not k or not d or k == d:
        return ""
    return (f"{underlying}: Kite says {', '.join(map(fmt, k))}, Dhan says {', '.join(map(fmt, d))}. "
            f"Check the exchange circular.")


def eve(expiry):
    """The last weekday (Monday-Friday) before expiry: Fri 06 Nov for Mon 09 Nov."""
    d = expiry - timedelta(days=1)
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def day_saved(folder, underlying, source, day):
    """True when the store has day's folder with summary.csv (the day was downloaded)."""
    try:
        path = fno.day_dir(folder, underlying, day, source)
    except fno.DayFolderError:
        return True     # two folders for the day: it was downloaded (the duplicate is reported elsewhere)
    except Exception:
        return False
    return bool(path) and os.path.exists(os.path.join(path, "summary.csv"))


def order_text(first):
    """(names, the download order) for the indexes in first (NIFTY first): "NIFTY first (Kite, then Dhan), then SENSEX"
    for one, "NIFTY first (Kite, then Dhan), then SENSEX (Kite, then Dhan)" for both."""
    first = [u for u in INDEXES if u in first]
    others = [u for u in INDEXES if u not in first]
    order = f"{first[0]} first (Kite, then Dhan)"
    if len(first) > 1:
        order += "".join(f", then {u} (Kite, then Dhan)" for u in first[1:])
    order += "".join(f", then {u}" for u in others)
    return " and ".join(first), order


def banner(nexts, now, saved):
    """{"level": "red" | "yellow" | "", "lines": [...]}. nexts: {underlying: next expiry or None}; saved(underlying,
    day) -> True when both live stores hold the day. Red on the expiry day until saved() (else to 23:59: the date
    changes), yellow the whole eve (the last weekday before it); both expiring the same day are named together,
    NIFTY first."""
    today = now.astimezone(fno.IST).date()
    red = [u for u in INDEXES if nexts.get(u) == today and not saved(u, today)]
    yellow = [u for u in INDEXES if nexts.get(u) and nexts[u] != today and eve(nexts[u]) == today]
    lines = []
    if red:
        names, order = order_text(red)
        verb = "expires" if len(red) == 1 else "expire"
        lines.append(f"⚠ {names} {verb} TODAY {fmt(today)}. After {fno.ready_at(today):%H:%M} download {order} (rule 33).")
    by_day = {}
    for u in yellow:
        by_day.setdefault(nexts[u], []).append(u)
    for day, us in sorted(by_day.items()):
        names, order = order_text(us)
        verb = "expires" if len(us) == 1 else "expire"
        lines.append(f"⚠ {names} {verb} on {fmt(day)} (next trading day). That evening after {fno.ready_at(day):%H:%M} "
                     f"download {order} (rule 33).")
    return {"level": "red" if red else "yellow" if yellow else "", "lines": lines}


def page_info(now=None, env=None, live=None, weekday=None):
    """Everything both pages (and nifty_daily.py --expiries) show: per index the next SHOW expiries from Kite and Dhan,
    where they came from ("live" / "saved" / "none"), agree yes/no, the mismatch warning, the moved-day reason; the
    one-line summary and the banner. live: {(source, underlying): today's live expiry list}; weekday(underlying) ->
    the usual weekday (config.weekly_expiry_weekday)."""
    now = (now or fno.now_ist()).astimezone(fno.IST)
    today = now.date()
    live = live or {}
    weekday = weekday or config.weekly_expiry_weekday
    stores = {s: live_store(s, env) for s in SOURCES}
    rows, nexts = [], {}
    for u in INDEXES:
        lists, origin = {}, {}
        for s in SOURCES:
            if live.get((s, u)):
                lists[s], origin[s] = upcoming(live[(s, u)], today), "live"
            else:
                lists[s] = upcoming(seen(stores[s], u, s), today)
                origin[s] = "saved" if lists[s] else "none"
        nxt = (lists["kite"] or lists["dhan"] or [None])[0]
        nexts[u] = nxt
        both = bool(lists["kite"]) and bool(lists["dhan"])
        mismatch = compare(u, lists["kite"], lists["dhan"])
        rows.append({"underlying": u, "next": nxt.isoformat() if nxt else "", "next_text": fmt(nxt) if nxt else "unknown",
                     "kite": [d.isoformat() for d in lists["kite"]], "dhan": [d.isoformat() for d in lists["dhan"]],
                     "origin": origin, "agree": (not mismatch) if both else None, "mismatch": mismatch,
                     "reason": moved_reason(nxt, weekday(u)) if nxt else ""})
    parts = [f"{r['underlying']} next expiry {r['next_text']}" for r in rows]
    agree = [r["agree"] for r in rows]
    tail = ("Kite = Dhan" if all(a is True for a in agree) else "Kite ≠ Dhan" if any(a is False for a in agree)
            else "one broker's list only" if any(r["next"] for r in rows) else "no saved expiry list yet")
    saved = lambda u, d: all(day_saved(stores[s], u, s, d) for s in SOURCES)
    b = banner(nexts, now, saved)
    special, _ = fno._special_sessions()
    extra = []
    for d, row in sorted((special or {}).items()):
        if row[1] and row[2]:
            continue
        if today - timedelta(days=10) <= d <= today + timedelta(days=10):
            extra.append(f"⚠ {row[0]} special session {d.isoformat()} ({fmt(d)}) has no times in "
                         "manual_special_sessions.csv; enter them before the session.")
    if extra:
        b = {"level": "red" if b["level"] == "red" else "yellow", "lines": list(b["lines"]) + extra}
    return {"today": today.isoformat(), "indexes": rows, "line": " · ".join(parts) + f" ({tail})",
            "banner": b}


def safe_page_info(**kw):
    """page_info for a page: never raises (a page always loads); {"error": ...} instead."""
    try:
        return page_info(**kw)
    except Exception as e:
        return {"error": f"{type(e).__name__}: {e}", "indexes": [], "line": "", "banner": {"level": "", "lines": []}}


def report(info):
    """nifty_daily.py --expiries: the text lines."""
    out = [f"Expiries (offline, from the live stores' expiries_seen.csv; today {info['today']})"]
    for r in info["indexes"]:
        k = ", ".join(fmt(fno.as_date(d)) for d in r["kite"]) or "none"
        d = ", ".join(fmt(fno.as_date(x)) for x in r["dhan"]) or "none"
        agree = {True: "yes", False: "NO", None: "n/a (one list only)"}[r["agree"]]
        out += [f"{r['underlying']}: next {r['next_text']}",
                f"  Kite ({r['origin']['kite']}): {k}",
                f"  Dhan ({r['origin']['dhan']}): {d}",
                f"  Kite = Dhan (next {COMPARE}): {agree}"]
        if r["mismatch"]:
            out.append(f"  WARNING {r['mismatch']}")
        if r["reason"]:
            out.append(f"  Moved: {r['reason']}")
    out.append("Banner: " + (" | ".join(info["banner"]["lines"]) or "none"))
    return [plain(line) for line in out]


def plain(text):
    """The page's signs in ASCII: a Windows console (cp1252) can't print them."""
    return text.replace("⚠", "!!").replace("≠", "!=")
