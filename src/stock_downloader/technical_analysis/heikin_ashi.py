import numpy as np

# import polars as pl
from pandas import DataFrame, Series


def heikin_ashi(
    open_data: Series,
    high_data: Series,
    low_data: Series,
    close_data: Series,
    prefix: str = "HA_",
) -> DataFrame:
    """Add Heikin-Ashi OHLC, trend direction, switches, and trend length."""

    # df = pl.from_pandas(df)

    open_prices = open_data.to_numpy().astype(float)
    high_prices = high_data.to_numpy().astype(float)
    low_prices = low_data.to_numpy().astype(float)
    close_prices = close_data.to_numpy().astype(float)

    row_count = len(close_data)
    ha_close = (open_prices + high_prices + low_prices + close_prices) / 4.0
    ha_open = np.empty(row_count, dtype=float)

    if row_count:
        ha_open[0] = (open_prices[0] + close_prices[0]) / 2.0

        for index in range(1, row_count):
            ha_open[index] = (ha_open[index - 1] + ha_close[index - 1]) / 2.0

    ha_high = np.maximum.reduce([high_prices, ha_open, ha_close])
    ha_low = np.minimum.reduce([low_prices, ha_open, ha_close])

    # Trend direction: 1 = bullish, -1 = bearish, 0 = neutral.
    trend = np.sign(ha_close - ha_open).astype(np.int8)

    # Trend switch: 1 = switch up, -1 = switch down, 0 = no switch.
    trend_switch = np.zeros(row_count, dtype=np.int8)

    if row_count > 1:
        changed = trend[1:] != trend[:-1]
        valid = (trend[1:] != 0) & (trend[:-1] != 0)

        trend_switch[1:] = np.where(
            changed & valid,
            trend[1:],
            0,
        )

    # Count consecutive candles in the current non-neutral trend.
    trend_length = np.zeros(row_count, dtype=np.int64)

    for index in range(row_count):
        if trend[index] != 0:
            if index > 0 and trend[index] == trend[index - 1]:
                trend_length[index] = trend_length[index - 1] + 1
            else:
                trend_length[index] = 1

    df = DataFrame()
    df[f"{prefix}open"] = ha_open
    df[f"{prefix}high"] = ha_high
    df[f"{prefix}low"] = ha_low
    df[f"{prefix}close"] = ha_close
    df[f"{prefix}trend"] = trend
    df[f"{prefix}trend_switch"] = trend_switch
    df[f"{prefix}trend_length"] = trend_length

    return df

    # return df.with_columns(
    #     pl.Series(f"{prefix}open", ha_open),
    #     pl.Series(f"{prefix}high", ha_high),
    #     pl.Series(f"{prefix}low", ha_low),
    #     pl.Series(f"{prefix}close", ha_close),
    #     pl.Series(f"{prefix}trend", trend),
    #     pl.Series(f"{prefix}trend_switch", trend_switch),
    #     pl.Series(f"{prefix}trend_length", trend_length),
    # ).to_pandas()


# import numpy as np
# import polars as pl
# from pandas import DataFrame


# def heikin_ashi(
#     df: DataFrame,
#     open_col: str = "open",
#     high_col: str = "high",
#     low_col: str = "low",
#     close_col: str = "close",
#     prefix: str = "HA_",
# ) -> pl.DataFrame:
#     """Add Heikin-Ashi OHLC, trend direction, switches, and trend length."""

#     df = pl.from_pandas(df)

#     open_prices = df[open_col].to_numpy().astype(float)
#     high_prices = df[high_col].to_numpy().astype(float)
#     low_prices = df[low_col].to_numpy().astype(float)
#     close_prices = df[close_col].to_numpy().astype(float)

#     row_count = len(df)
#     ha_close = (open_prices + high_prices + low_prices + close_prices) / 4.0
#     ha_open = np.empty(row_count, dtype=float)

#     if row_count:
#         ha_open[0] = (open_prices[0] + close_prices[0]) / 2.0

#         for index in range(1, row_count):
#             ha_open[index] = (ha_open[index - 1] + ha_close[index - 1]) / 2.0

#     ha_high = np.maximum.reduce([high_prices, ha_open, ha_close])
#     ha_low = np.minimum.reduce([low_prices, ha_open, ha_close])

#     # Trend direction: 1 = bullish, -1 = bearish, 0 = neutral.
#     trend = np.sign(ha_close - ha_open).astype(np.int8)

#     # Trend switch: 1 = switch up, -1 = switch down, 0 = no switch.
#     trend_switch = np.zeros(row_count, dtype=np.int8)

#     if row_count > 1:
#         changed = trend[1:] != trend[:-1]
#         valid = (trend[1:] != 0) & (trend[:-1] != 0)

#         trend_switch[1:] = np.where(
#             changed & valid,
#             trend[1:],
#             0,
#         )

#     # Count consecutive candles in the current non-neutral trend.
#     trend_length = np.zeros(row_count, dtype=np.int64)

#     for index in range(row_count):
#         if trend[index] != 0:
#             if index > 0 and trend[index] == trend[index - 1]:
#                 trend_length[index] = trend_length[index - 1] + 1
#             else:
#                 trend_length[index] = 1

#     return df.with_columns(
#         pl.Series(f"{prefix}open", ha_open),
#         pl.Series(f"{prefix}high", ha_high),
#         pl.Series(f"{prefix}low", ha_low),
#         pl.Series(f"{prefix}close", ha_close),
#         pl.Series(f"{prefix}trend", trend),
#         pl.Series(f"{prefix}trend_switch", trend_switch),
#         pl.Series(f"{prefix}trend_length", trend_length),
#     ).to_pandas()
