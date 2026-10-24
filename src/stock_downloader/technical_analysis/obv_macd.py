from __future__ import annotations

from collections.abc import Callable

import numpy as np
import pandas as pd

import talib


def _arr(x) -> np.ndarray:
    """Convert input to a float64 NumPy array."""
    return np.asarray(x, dtype=np.float64)


def _ema(x, n: int) -> np.ndarray:
    return talib.EMA(_arr(x), timeperiod=n)


def _sma(x, n: int) -> np.ndarray:
    return talib.SMA(_arr(x), timeperiod=n)


def _dema(x, n: int) -> np.ndarray:
    return talib.DEMA(_arr(x), timeperiod=n)


def _tema(x, n: int) -> np.ndarray:
    return talib.TEMA(_arr(x), timeperiod=n)


def _wma(x, n: int) -> np.ndarray:
    return talib.WMA(_arr(x), timeperiod=n)


def _hma(x, n: int) -> np.ndarray:
    """Hull moving average."""
    x = _arr(x)
    half = max(1, n // 2)
    root = max(1, int(np.sqrt(n)))
    return _wma(2 * _wma(x, half) - _wma(x, n), root)


def _lag(x, periods: int) -> np.ndarray:
    """Lag without looking forward; initial values are NaN."""
    x = _arr(x)
    out = np.full(len(x), np.nan)
    if periods == 0:
        return x.copy()
    if periods < len(x):
        out[periods:] = x[:-periods]
    return out


def _zlema(x, n: int) -> np.ndarray:
    """Zero-lag EMA using a lag-adjusted input."""
    x = _arr(x)
    lag = (n - 1) // 2
    adjusted = x + (x - _lag(x, lag))
    return _ema(adjusted, n)


def _zldema(x, n: int) -> np.ndarray:
    """DEMA applied to a zero-lag-adjusted input."""
    x = _arr(x)
    lag = (n - 1) // 2
    return _dema(x + (x - _lag(x, lag)), n)


def _zltema(x, n: int) -> np.ndarray:
    """TEMA applied to a zero-lag-adjusted input."""
    x = _arr(x)
    lag = (n - 1) // 2
    return _tema(x + (x - _lag(x, lag)), n)


def _tdema(x, n: int) -> np.ndarray:
    """Third-order extrapolation of repeated DEMA."""
    x = _arr(x)
    d1 = _dema(x, n)
    d2 = _dema(d1, n)
    d3 = _dema(d2, n)
    return 3 * d1 - 3 * d2 + d3


def _ttema(x, n: int) -> np.ndarray:
    """Third-order extrapolation of repeated TEMA."""
    x = _arr(x)
    t1 = _tema(x, n)
    t2 = _tema(t1, n)
    t3 = _tema(t2, n)
    return 3 * t1 - 3 * t2 + t3


def _thma(x, n: int) -> np.ndarray:
    """Third-order extrapolation of repeated Hull moving averages."""
    x = _arr(x)
    h1 = _hma(x, n)
    h2 = _hma(h1, n)
    h3 = _hma(h2, n)
    return 3 * h1 - 3 * h2 + h3


def _dzlema(x, n: int) -> np.ndarray:
    """Double application of ZLEMA."""
    return _zlema(_zlema(x, n), n)


def _tzlema(x, n: int) -> np.ndarray:
    """Triple application of ZLEMA."""
    return _zlema(_zlema(_zlema(x, n), n), n)


def _llema(x, n: int) -> np.ndarray:
    """
    Low-lag EMA variant:
    EMA of 2*EMA(x, n//2) - EMA(x, n).
    """
    x = _arr(x)
    half = max(1, n // 2)
    return _ema(2 * _ema(x, half) - _ema(x, n), n)


def _nma(x, n: int, len1: int) -> np.ndarray:
    """
    Nonlinear moving-average variant:
    EMA(x, n) + EMA(x - EMA(x, n), len1).
    """
    x = _arr(x)
    base = _ema(x, n)
    return base + _ema(x - base, len1)


def _moving_average(
    x,
    length: int,
    kind: str,
    len1: int | None = None,
) -> np.ndarray:
    """Apply a supported moving-average type."""
    if length < 1:
        raise ValueError("Moving-average lengths must be >= 1.")

    kind = kind.upper()
    x = _arr(x)

    functions: dict[str, Callable] = {
        "SMA": _sma,
        "EMA": _ema,
        "DEMA": _dema,
        "TEMA": _tema,
        "TDEMA": _tdema,
        "TTEMA": _ttema,
        "THMA": _thma,
        "ZLEMA": _zlema,
        "ZLDEMA": _zldema,
        "ZLTEMA": _zltema,
        "DZLEMA": _dzlema,
        "TZLEMA": _tzlema,
        "LLEMA": _llema,
    }

    if kind == "NMA":
        return _nma(x, length, len1 or length)

    if kind not in functions:
        raise ValueError(f"Unsupported MA type {kind!r}. Choose from {sorted([*functions, 'NMA'])}.")

    return functions[kind](x, length)


def obv_macd(
    open_data: pd.Series | np.ndarray,
    high_data: pd.Series | np.ndarray,
    low_data: pd.Series | np.ndarray,
    close_data: pd.Series | np.ndarray,
    volume_data: pd.Series | np.ndarray,
    ma_type: str = "LLEMA",
    fast_length: int = 12,
    slow_length: int = 26,
    signal_length: int = 9,
    len1: int | None = 50,
    strength_length: int = 120,
    strength_smoothing: int = 9,
    crossover_epsilon: float = 0.0,
) -> pd.DataFrame:
    """
    Calculate OBV-based MACD and crossover signals.

    Inputs must represent one symbol, sorted earliest to latest.
    OHLCV inputs must have equal lengths.

    Returns:
        macd_line, signal_line, histogram,
        crossover_status, bullish_cross, bearish_cross,
        crossover_point.
    """
    if min(fast_length, slow_length, signal_length) < 1:
        raise ValueError("All MACD lengths must be >= 1.")
    if crossover_epsilon < 0:
        raise ValueError("crossover_epsilon must be >= 0.")

    inputs = [open_data, high_data, low_data, close_data, volume_data]
    arrays = [_arr(x) for x in inputs]

    if len({len(x) for x in arrays}) != 1:
        raise ValueError("All OHLCV inputs must have equal lengths.")

    close = arrays[3]
    volume = arrays[4]

    # Match Pine: cumulative sign(change(close)) * volume.
    # The first bar has no prior close, so its contribution is zero.
    price_change = np.diff(close, prepend=close[0])
    signed_volume = np.sign(price_change) * volume
    obv = np.cumsum(signed_volume)

    # Apply the selected MA to both OBV legs and the signal leg.
    fast_ma = _moving_average(obv, fast_length, ma_type, len1)
    slow_ma = _moving_average(obv, slow_length, ma_type, len1)
    macd_line = fast_ma - slow_ma
    signal_line = _moving_average(macd_line, signal_length, ma_type, len1)
    histogram = macd_line - signal_line

    # Strict crossovers, matching Pine crossover/crossunder semantics.
    valid = np.isfinite(macd_line) & np.isfinite(signal_line)
    difference = macd_line - signal_line

    previous_difference = np.roll(difference, 1)
    previous_valid = np.roll(valid, 1)
    previous_valid[0] = False

    bullish = valid & previous_valid & (difference > crossover_epsilon) & (previous_difference <= crossover_epsilon)
    bearish = valid & previous_valid & (difference < -crossover_epsilon) & (previous_difference >= -crossover_epsilon)

    status = np.full(len(close), 0, dtype=object)
    status[bullish] = 1
    status[bearish] = -1

    # Point is populated only at crossover bars.
    crossover_point = np.full(len(close), 0)
    crossover_point[bullish | bearish] = macd_line[bullish | bearish]

    histogram_status = np.where(histogram > 0, 1, np.where(histogram < 0, -1, 0))

    index = close_data.index if isinstance(close_data, pd.Series) else pd.RangeIndex(len(close))

    # Normalize the MACD histogram by its rolling standard deviation.
    # This removes the scale associated with absolute volume.
    strength_std = talib.STDDEV(
        _arr(histogram),
        timeperiod=strength_length,
        nbdev=1.0,
    )

    normalized_strength = np.full(len(histogram), np.nan)

    valid_std = np.isfinite(histogram) & np.isfinite(strength_std) & (strength_std > 1e-12)

    normalized_strength[valid_std] = histogram[valid_std] / strength_std[valid_std]

    # Smooth the normalized strength without allowing leading NaNs
    # to contaminate the entire TA-Lib moving-average calculation.
    strength_line = np.full(len(histogram), np.nan)
    valid_indices = np.flatnonzero(np.isfinite(normalized_strength))

    if len(valid_indices):
        start = valid_indices[0]
        strength_line[start:] = _moving_average(
            normalized_strength[start:],
            strength_smoothing,
            ma_type,
            len1,
        )

    return pd.DataFrame(
        {
            "obv_macd_line": macd_line,
            "obv_signal_line": signal_line,
            "obv_histogram": histogram,
            "obv_crossover_status": status,
            "obv_histogram_status": histogram_status,
            "obv_crossover_point": crossover_point,
            "obv_normalized_strength": normalized_strength,
            "obv_smoothed_strength": strength_line,
        },
        index=index,
    )
