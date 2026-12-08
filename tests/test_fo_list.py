"""P257: backfill/equity/fo_list.py, the day's F&O stock list (STF rows of the stored NSE F&O bhavcopy) and the
CLOSING_AUCTION rule by era. Fake zips in tmp folders only; no network; the real .env is never read."""
import io
import os
import zipfile
from datetime import date

import numpy as np
import pytest

from backfill.equity import fo_list as fl

HEADER = ("TradDt,BizDt,Sgmt,Src,FinInstrmTp,FinInstrmId,ISIN,TckrSymb,SctySrs,XpryDt,FininstrmActlXpryDt,StrkPric,"
          "OptnTp,FinInstrmNm,OpnPric,HghPric,LwPric,ClsPric,LastPric")
NEW = date(2026, 12, 7)
OLD = date(2026, 12, 4)


def write_fo_zip(root, day, stf, others=("NIFTY",), variant="with_zero_volume", index="NIFTY_FnO_1min",
                 folder_tail="exp-2026-12-08_withZeroVol_dl-2026-12-07_2018", raw=None):
    """A stored NSE F&O bhavcopy zip of day under root/<variant>/<index>/<day>_<tail>/bhavcopy/ (as the evening F&O
    download keeps it): one STF row per symbol in stf (two for the first, like near / next month), STO rows of the
    same stocks, IDF / IDO rows of others. raw: the zip's bytes instead (a broken file)."""
    d = os.path.join(root, variant, index, f"{day:%Y-%m-%d}_{folder_tail}", "bhavcopy")
    os.makedirs(d, exist_ok=True)
    name = f"BhavCopy_NSE_FO_0_0_0_{day:%Y%m%d}_F_0000.csv"
    path = os.path.join(d, name + ".zip")
    if raw is not None:
        with open(path, "wb") as f:
            f.write(raw)
        return path
    rows = [HEADER]
    for k, s in enumerate(stf):
        for n in range(2 if k == 0 else 1):
            rows.append(f"{day:%Y-%m-%d},{day:%Y-%m-%d},FO,NSE,STF,{100 + k}{n},,{s},,2026-12-29,2026-12-29,,,"
                        f"{s}26DECFUT,1,1,1,1,1")
        rows.append(f"{day:%Y-%m-%d},{day:%Y-%m-%d},FO,NSE,STO,{200 + k},,{s},,2026-12-29,2026-12-29,100,CE,"
                    f"{s}26DEC100CE,1,1,1,1,1")
    for k, s in enumerate(others):
        rows.append(f"{day:%Y-%m-%d},{day:%Y-%m-%d},FO,NSE,IDF,{300 + k},,{s},,2026-12-29,2026-12-29,,,"
                    f"{s}26DECFUT,1,1,1,1,1")
        rows.append(f"{day:%Y-%m-%d},{day:%Y-%m-%d},FO,NSE,IDO,{400 + k},,{s},,2026-12-08,2026-12-08,26000,PE,"
                    f"{s}26DEC26000PE,1,1,1,1,1")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr(name, "\n".join(rows) + "\n")
    with open(path, "wb") as f:
        f.write(buf.getvalue())
    return path


@pytest.fixture
def fo_env(tmp_path):
    """Two fake F&O raw folders (FNO_RAW_KITE, FNO_RAW_DHAN) and a log; fo_list is reset after the test."""
    kite, dhan = str(tmp_path / "fno_kite"), str(tmp_path / "fno_dhan")
    lines = []
    env = {"FNO_RAW_KITE": kite, "FNO_RAW_DHAN": dhan}
    fl.begin(lines.append, env)
    yield {"kite": kite, "dhan": dhan, "env": env, "lines": lines}
    fl.begin()


def test_list_found_stf_rows_only(fo_env):
    write_fo_zip(fo_env["kite"], NEW, ["RELIANCE", "INFY", "SIEMENS"], others=("NIFTY", "BANKNIFTY"))
    assert fl.fo_stocks(NEW) == frozenset({"RELIANCE", "INFY", "SIEMENS"})      # no index, no option-only row
    assert fl.fo_stocks("2026-12-07") == fl.fo_stocks(NEW)                       # a string day too
    assert fo_env["lines"] == [] and fl.missing_days() == [] and fl.missing_text() == ""


def test_bse_or_other_day_files_never_match(fo_env):
    write_fo_zip(fo_env["kite"], OLD, ["RELIANCE"])                              # another day
    d = os.path.join(fo_env["kite"], "with_zero_volume", "SENSEX_FnO_1min", "2026-12-07_x", "bhavcopy")
    os.makedirs(d)
    with open(os.path.join(d, "BhavCopy_BSE_FO_0_0_0_20261207_F_0000.csv.zip"), "wb") as f:
        f.write(b"not read")
    assert fl.bhav_zips(NEW) == [] and fl.fo_stocks(NEW) is None


def test_zip_missing_or_unreadable_is_none(fo_env):
    assert fl.fo_stocks(NEW) is None
    fl.begin(fo_env["lines"].append, fo_env["env"])
    write_fo_zip(fo_env["kite"], NEW, [], raw=b"PK broken")
    assert fl.fo_stocks(NEW) is None                                            # a broken zip: no list, no crash
    fl.begin(fo_env["lines"].append, fo_env["env"])
    write_fo_zip(fo_env["kite"], NEW, [], folder_tail="b")                       # a readable file without STF rows
    assert fl.fo_stocks(NEW) is None


def test_kite_missing_dhan_and_without_variant_used(fo_env):
    write_fo_zip(fo_env["dhan"], NEW, ["TCS"], variant="without_zero_volume", index="NIFTY_FnO_1min_Dhan")
    assert fl.fo_stocks(NEW) == frozenset({"TCS"})
    write_fo_zip(fo_env["kite"], NEW, ["TCS", "HDFCBANK"])
    fl.begin(fo_env["lines"].append, fo_env["env"])
    assert fl.fo_stocks(NEW) == frozenset({"TCS", "HDFCBANK"})                 # Kite's store first


def test_list_cached_for_one_run(fo_env):
    path = write_fo_zip(fo_env["kite"], NEW, ["RELIANCE"])
    assert fl.fo_stocks(NEW) == frozenset({"RELIANCE"})
    os.remove(path)
    assert fl.fo_stocks(NEW) == frozenset({"RELIANCE"})                         # read once per run
    fl.begin(fo_env["lines"].append, fo_env["env"])
    assert fl.fo_stocks(NEW) is None                                           # a new run reads again


def test_auction_rows_by_era(fo_env, monkeypatch):
    write_fo_zip(fo_env["kite"], NEW, ["RELIANCE"])
    asked = []
    real = fl.bhav_zips
    monkeypatch.setattr(fl, "bhav_zips", lambda day: asked.append(day) or real(day))
    dates = [OLD, OLD, OLD, NEW, NEW, NEW]
    syms = ["RELIANCE", "SMALL", "RELIANCE", "RELIANCE", "SMALL", None]
    bars = np.array(["15:14", "15:14", "15:29", "15:29", "15:29", "15:29"], dtype=object)
    got = fl.auction_rows(dates, syms, bars)
    assert list(got) == [True, True, False, True, False, False]
    assert asked == [NEW]                                                      # days before 2026-12-07 read no zip
    assert list(fl.auction_rows([], [], np.array([], dtype=object))) == []


def test_old_window_unchanged(fo_env):
    bars = ["14:59", "15:00", "15:14", "15:28", "15:29", "11:43", ""]
    got = fl.auction_rows([OLD] * len(bars), ["X"] * len(bars), np.array(bars, dtype=object))
    assert list(got) == [False, True, True, True, False, False, False]
    assert (fl.OLD_FROM, fl.OLD_TO, fl.CAS_NEW_FROM) == ("15:00", "15:29", date(2026, 12, 7))


def test_missing_list_warned_once_and_counted(fo_env):
    d8 = date(2026, 12, 8)
    got = fl.auction_rows([NEW, NEW, d8], ["RELIANCE", "INFY", "RELIANCE"],
                          np.array(["15:29", "15:14", "15:29"], dtype=object))
    assert not got.any()                                                       # no list: CLOSE_DIFF, never guessed
    assert fo_env["lines"] == [
        "WARNING: F&O stock list missing for 2026-12-07 (no readable NSE F&O bhavcopy in the F&O raw folders): "
        "its closes stay CLOSE_DIFF",
        "WARNING: F&O stock list missing for 2026-12-08 (no readable NSE F&O bhavcopy in the F&O raw folders): "
        "its closes stay CLOSE_DIFF"]
    fl.auction_rows([NEW], ["RELIANCE"], np.array(["15:29"], dtype=object))
    assert len(fo_env["lines"]) == 2                                           # once per day
    assert fl.missing_days() == [NEW, d8]
    assert fl.missing_text() == "F&O list missing: 2 days (2026-12-07, 2026-12-08): their closes stay CLOSE_DIFF"
    fl.begin(fo_env["lines"].append, fo_env["env"])
    assert fl.missing_text() == ""                                             # a new run starts at 0


def test_two_worker_threads_read_the_list_once(fo_env, monkeypatch):
    """Kite's update derives in 2 worker threads: a thread asking while the other reads the zip waits for the list;
    it never sees an empty placeholder (a false CLOSE_DIFF and a false 'list missing')."""
    import threading
    import time
    write_fo_zip(fo_env["kite"], NEW, ["RELIANCE"])
    real, reads = fl.read_stf, []

    def slow(path):
        reads.append(path)
        time.sleep(0.3)
        return real(path)
    monkeypatch.setattr(fl, "read_stf", slow)
    got = [None, None]

    def ask(k):
        got[k] = fl.auction_rows([NEW], ["RELIANCE"], np.array(["15:29"], dtype=object))[0]
    t = [threading.Thread(target=ask, args=(k,)) for k in (0, 1)]
    t[0].start()
    time.sleep(0.05)
    t[1].start()
    for x in t:
        x.join()
    assert got == [True, True] and len(reads) == 1
    assert fl.missing_days() == [] and fo_env["lines"] == []
