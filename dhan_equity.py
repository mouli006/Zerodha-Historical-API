"""Dhan 1-minute data of every live NSE stock, next to Kite (#260 part 1, D257; backfill/equity/dhan_client.py,
dhan_scrip.py, dhan_store.py, dhan_update.py; docs/dev/dhan_equity.md). A separate store: equity_1min_dhan/; the
Kite store, the bhavcopy and the security master are only read.

    python dhan_equity.py update [--target YYYY-MM-DD] [--dry-run] [--speed 4] [--refetch]
                                 [--folder ABS] [--root ABS] [--env-dir ABS]
        one call per matched stock for the target day (default: the newest bhavcopy day); --dry-run: no Dhan call,
        nothing written; --refetch: replace stored days (old bars archived first); --root: another store folder
        (e.g. a scratch test folder); --env-dir: read the Dhan token and folder settings from the secrets file in
        that folder (a git worktree has none). The token is never printed.
    python dhan_equity.py compare --date YYYY-MM-DD [--out ABS] [--folder ABS] [--root ABS] [--env-dir ABS]
        Dhan vs Kite vs bhavcopy for one day, read only, flag only; a new folder (default
        <folder>/analysis/dhan_vs_kite_<date>, never overwritten: _b, _c ...)

Never together with the Dhan F&O download (shared Data API limit), the Kite update or equity_update.py: update
refuses while their locks are held. Exit codes: 0 done; 1 some stock-days failed (run again: stored days are
skipped); 2 bad arguments, not built, no bhavcopy for the target, a folder inside the repo; 3 Dhan refused the token
or the plan, or no valid token (stored days are kept); 4 a lock is held / a writer runs."""
import argparse
import os
import sys

from backfill.equity import dhan_client as dc
from backfill.equity import dhan_update as du
from backfill.equity import security_master as sm
from backfill.locks import LockBusy


def speed(text):
    v = float(text)
    if not 0 < v <= dc.MAX_SPEED:
        raise argparse.ArgumentTypeError(f"must be more than 0 and at most {dc.MAX_SPEED} requests a second")
    return v


def day(text):
    try:
        return sm.as_date(text)
    except ValueError:
        raise argparse.ArgumentTypeError("must be a date YYYY-MM-DD")


def console_safe():
    """A console line never crashes on a character (P246): the Windows console / a PowerShell pipe is cp1252, so a
    character it cannot show (the summary's Greek delta) becomes '?'. Files stay UTF-8."""
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(errors="replace")
            except (ValueError, OSError):
                pass


def main(argv=None):
    console_safe()
    p = argparse.ArgumentParser(description="Dhan 1-minute data of every live NSE stock (next to Kite).")
    sub = p.add_subparsers(dest="cmd", required=True)
    up = sub.add_parser("update", help="one day of every matched stock")
    up.add_argument("--target", type=day, help="the day (default: the newest bhavcopy day)")
    up.add_argument("--dry-run", action="store_true", help="no Dhan call, nothing written")
    up.add_argument("--speed", type=speed, default=dc.SPEED,
                    help=f"requests a second (default {dc.SPEED:g}, at most {dc.MAX_SPEED:g})")
    up.add_argument("--refetch", action="store_true", help="replace stored days (old bars archived first)")
    cp = sub.add_parser("compare", help="Dhan vs Kite vs bhavcopy for one day (read only)")
    cp.add_argument("--date", type=day, required=True)
    cp.add_argument("--out", help="output folder (absolute; default <folder>/analysis/dhan_vs_kite_<date>)")
    for sp in (up, cp):
        sp.add_argument("--folder", help="data folder (absolute), default EQUITY_DATA_DIR, else KITE_DATA_DIR")
        sp.add_argument("--root", help="Dhan store folder (absolute), default <folder>/equity_1min_dhan")
        sp.add_argument("--env-dir", help="read the settings and the Dhan token from this folder (absolute)")
    args = p.parse_args(argv)
    for name in ("folder", "root", "env_dir", "out"):
        v = getattr(args, name, None)
        if v and not os.path.isabs(v):
            p.error(f"--{name.replace('_', '-')} must be an absolute path")
    try:
        if args.cmd == "update":
            res = du.update(args.folder, args.root, args.target, args.dry_run, args.speed, args.refetch,
                            args.env_dir)
            return res["exit"]
        du.compare(args.folder, args.date, args.root, args.out, args.env_dir)
        return 0
    except (du.Busy, LockBusy) as e:
        print(f"Not run: {e}", file=sys.stderr)
        return 4
    except du.StopAnswer as e:
        print(f"Dhan log-in needed: {e}", file=sys.stderr)
        return 3
    except du.DhanUpdateError as e:
        print(f"Not run: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
