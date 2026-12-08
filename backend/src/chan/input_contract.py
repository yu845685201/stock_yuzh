"""Calendar range trimming; never repairs missing days with older bars."""

from dataclasses import dataclass
import pandas as pd


@dataclass
class ChanInput:
    frame: pd.DataFrame
    expected_bars: int
    window_start: str


def prepare_chan_input(frame, as_of, trading_days, list_date=None, window_days=520):
    days = sorted(set(str(d) for d in trading_days if str(d) <= str(as_of)))[-window_days:]
    if not days:
        raise ValueError("Missing trading calendar")
    start = days[0]
    f = frame[
        (frame.trade_date.astype(str) >= start) & (frame.trade_date.astype(str) <= str(as_of))
    ].copy()
    if f.trade_date.duplicated().any():
        raise ValueError("Duplicate trading days")
    if not f.trade_date.is_monotonic_increasing:
        f = f.sort_values("trade_date")
    expected = sum(d >= max(start, str(list_date or start)) for d in days)
    return ChanInput(f, expected, start)
