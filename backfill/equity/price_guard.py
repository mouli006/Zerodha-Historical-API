"""The loaded-day price rule shared by the data audit's price check (#251) and the combined loader's price guard
(#282; docs/dev/equity_minute_combined.md, docs/dev/data_audit.md). Pure functions on days.parquet rows; reads
nothing by itself. Never imports minute_combined or audit_prices (no import circle)."""
import numpy as np
import pandas as pd

from backfill.equity import minute_store as ms

CLOSE, HIGHLOW = "CLOSE", "HIGHLOW"
CLOSE_OFF, HL_OFF = 0.05, 0.20


def loaded_values(src, d):
    """(close, high, low) arrays of the loaded day values of days.parquet rows d: Kite converted with
    minute_store.convert, ICICI minute x icici_scale."""
    if src == "KITE":
        m = pd.DataFrame({c: pd.to_numeric(d[f"minute_{c}"], errors="coerce").to_numpy(float)
                          for c in ("open", "high", "low", "close")})
        for c in ("ratio", "kite_multiplier", "kite_difference", "minute_scale"):
            m[c] = pd.to_numeric(d[c], errors="coerce").to_numpy(float)
        m["kind"] = d["kind"].to_numpy()
        m["volume"], m["minute_volume_scale"], m["vol_ratio"] = 0.0, 1.0, 1.0
        out = ms.convert(m)
        return out["close"], out["high"], out["low"]
    s = pd.to_numeric(d["icici_scale"], errors="coerce").to_numpy(float)
    return tuple(pd.to_numeric(d[f"minute_{c}"], errors="coerce").to_numpy(float) * s for c in ("close", "high", "low"))


def price_lists(loaded_close, loaded_high, loaded_low, bhav_close, bhav_last, bhav_high, bhav_low):
    """(close_off, hl_off, list) arrays of one day table's values against the NSE bhavcopy:
    close_off = min(|close / close - 1|, |close / LAST - 1|);
    hl_off = max(|high / high - 1|, |low / low - 1|);
    list = CLOSE when close_off > CLOSE_OFF, else HIGHLOW when hl_off > HL_OFF, else "".
    A missing price gives NaN and is never listed; a bhavcopy price of 0 (or less) counts as missing (P324)."""
    bhav_close, bhav_last, bhav_high, bhav_low = (np.where(x > 0, x, np.nan)
                                                  for x in (bhav_close, bhav_last, bhav_high, bhav_low))
    with np.errstate(divide="ignore", invalid="ignore"):
        co = np.fmin(np.abs(loaded_close / bhav_close - 1), np.abs(loaded_close / bhav_last - 1))
        hl = np.fmax(np.abs(loaded_high / bhav_high - 1), np.abs(loaded_low / bhav_low - 1))
    lst = np.where(co > CLOSE_OFF, CLOSE, np.where(hl > HL_OFF, HIGHLOW, ""))
    return co, hl, lst
