# from __future__ import annotations

# from tqdm.auto import tqdm
# import toml
# from sklearn.model_selection import ParameterGrid, ParameterSampler
from collections.abc import Mapping

# pd.set_option("display.max_columns", None)
# import ipywidgets as widgets
# import pandas as pd
# import plotly.graph_objects as go
# from IPython.display import clear_output, display
import numpy as np

# import duckdb
# from pathlib import Path
import pandas as pd


def find_regression_candidates(
    regression_df: pd.DataFrame,
    price_df: pd.DataFrame,
    window_size: int = 10,
) -> pd.DataFrame:
    """Find qualifying long/short regressions and calculate their metrics."""

    regression_columns = [
        "symbol",
        "date",
        "start_date",
        "k",
        "n",
        "slope",
        "r_value",
        "stddev",
        "line_start_y",
        "line_end_y",
        "upper_line_start_y",
        "upper_line_end_y",
        "lower_line_start_y",
        "lower_line_end_y",
    ]

    price_columns = ["symbol", "date", "high", "low", "close"]

    metric_columns = [
        "low_to_long_lower_ratio",
        "close_to_long_lower_ratio",
        "short_to_long_stddev_ratio",
        "short_start_high_to_long_upper_ratio",
        "short_start_close_to_long_upper_ratio",
        "lowest_window_low_to_long_lower_ratio",
        "lowest_window_close_to_long_lower_ratio",
        "short_start_highest_window_high_to_long_upper_ratio",
        "short_start_highest_window_close_to_long_upper_ratio",
    ]

    # Validate the inputs.
    missing_regression = set(regression_columns) - set(regression_df.columns)
    missing_prices = set(price_columns) - set(price_df.columns)

    if missing_regression:
        raise ValueError(f"Missing regression columns: {sorted(missing_regression)}")

    if missing_prices:
        raise ValueError(f"Missing price columns: {sorted(missing_prices)}")

    if window_size < 1:
        raise ValueError("window_size must be at least 1.")

    # Prepare the input data.
    regressions = regression_df[regression_columns].copy()
    prices = price_df[price_columns].copy()

    regressions["date"] = pd.to_datetime(regressions["date"])
    regressions["start_date"] = pd.to_datetime(regressions["start_date"])
    prices["date"] = pd.to_datetime(prices["date"])

    if prices.duplicated(["symbol", "date"]).any():
        raise ValueError("price_df must contain one row per symbol and date.")

    # Identify qualifying long and short regressions.
    long_lines = regressions.loc[(regressions["k"] >= 265) & (regressions["slope"] > 0)].copy()

    short_lines = regressions.loc[regressions["k"].between(10, 180) & (regressions["slope"] < 0)].copy()

    # Prefix regression parameters to distinguish the two lines.
    line_columns = [col for col in regression_columns if col not in ("symbol", "date")]

    long_lines = long_lines.rename(columns={col: f"long_{col}" for col in line_columns})

    short_lines = short_lines.rename(columns={col: f"short_{col}" for col in line_columns})

    # Match every qualifying pair on the same symbol and index date.
    candidates = long_lines.merge(
        short_lines,
        on=["symbol", "date"],
        how="inner",
        validate="many_to_many",
    )

    output_columns = (
        ["symbol", "date"] + [f"long_{col}" for col in line_columns] + [f"short_{col}" for col in line_columns] + metric_columns
    )

    if candidates.empty:
        return pd.DataFrame(columns=output_columns)

    # Attach prices on the index date.
    index_prices = prices.rename(
        columns={
            "high": "index_high",
            "low": "index_low",
            "close": "index_close",
        }
    )

    candidates = candidates.merge(
        index_prices,
        on=["symbol", "date"],
        how="left",
        validate="many_to_one",
    )

    # Attach prices on the short regression's start date.
    short_start_prices = prices.rename(
        columns={
            "date": "short_start_date",
            "high": "short_start_high",
            "close": "short_start_close",
        }
    )[
        [
            "symbol",
            "short_start_date",
            "short_start_high",
            "short_start_close",
        ]
    ]

    candidates = candidates.merge(
        short_start_prices,
        on=["symbol", "short_start_date"],
        how="left",
        validate="many_to_one",
    )

    # Interpolate a regression boundary at a specified date.
    def interpolate_line(
        start_date: pd.Series,
        end_date: pd.Series,
        start_y: pd.Series,
        end_y: pd.Series,
        target_date: pd.Series,
    ) -> pd.Series:
        total_days = (end_date - start_date).dt.days
        elapsed_days = (target_date - start_date).dt.days

        fraction = elapsed_days.div(total_days.replace(0, np.nan))

        return start_y + fraction * (end_y - start_y)

    # Calculate rolling price extremes for each symbol.
    prices = prices.sort_values(["symbol", "date"]).reset_index(drop=True)

    extreme_specs = [
        ("low", "window_low", "min"),
        ("close", "window_close_low", "min"),
        ("high", "window_high", "max"),
        ("close", "window_close_high", "max"),
    ]

    for source_col, result_col, operation in extreme_specs:
        grouped_prices = prices.groupby("symbol", sort=False)[source_col]

        rolling = grouped_prices.transform(
            lambda values: (
                values.rolling(
                    window=window_size,
                    min_periods=window_size,
                ).min()
                if operation == "min"
                else values.rolling(
                    window=window_size,
                    min_periods=window_size,
                ).max()
            )
        )

        prices[result_col] = rolling

        # Record the date on which each extreme occurred.
        extreme_func = np.argmin if operation == "min" else np.argmax

        row_indices = grouped_prices.transform(
            lambda values: values.rolling(
                window=window_size,
                min_periods=window_size,
            ).apply(
                lambda window: window.index[extreme_func(window.to_numpy())],
                raw=False,
            )
        )

        prices[f"{result_col}_date"] = row_indices.map(prices["date"])

    # Attach rolling minimums ending on the index date.
    index_extremes = prices[
        [
            "symbol",
            "date",
            "window_low",
            "window_low_date",
            "window_close_low",
            "window_close_low_date",
        ]
    ]

    candidates = candidates.merge(
        index_extremes,
        on=["symbol", "date"],
        how="left",
        validate="many_to_one",
    )

    # Attach rolling maximums ending on the short start date.
    short_start_extremes = prices[
        [
            "symbol",
            "date",
            "window_high",
            "window_high_date",
            "window_close_high",
            "window_close_high_date",
        ]
    ].rename(
        columns={
            "date": "short_start_date",
            "window_high": "short_start_window_high",
            "window_high_date": "short_start_window_high_date",
            "window_close_high": "short_start_window_close_high",
            "window_close_high_date": ("short_start_window_close_high_date"),
        }
    )

    candidates = candidates.merge(
        short_start_extremes,
        on=["symbol", "short_start_date"],
        how="left",
        validate="many_to_one",
    )

    # (a) Index-date low / long lower line at the index date.
    candidates["low_to_long_lower_ratio"] = candidates["index_low"].div(candidates["long_lower_line_end_y"].replace(0, np.nan))

    # (b) Index-date close / long lower line at the index date.
    candidates["close_to_long_lower_ratio"] = candidates["index_close"].div(candidates["long_lower_line_end_y"].replace(0, np.nan))

    # (c) Short standard deviation / long standard deviation.
    candidates["short_to_long_stddev_ratio"] = candidates["short_stddev"].div(candidates["long_stddev"].replace(0, np.nan))

    # Evaluate the long upper line at the short start date.
    candidates["long_upper_at_short_start"] = interpolate_line(
        candidates["long_start_date"],
        candidates["date"],
        candidates["long_upper_line_start_y"],
        candidates["long_upper_line_end_y"],
        candidates["short_start_date"],
    )

    # (d) High on short start date / long upper line on that date.
    candidates["short_start_high_to_long_upper_ratio"] = candidates["short_start_high"].div(
        candidates["long_upper_at_short_start"].replace(0, np.nan)
    )

    # (e) Close on short start date / long upper line on that date.
    candidates["short_start_close_to_long_upper_ratio"] = candidates["short_start_close"].div(
        candidates["long_upper_at_short_start"].replace(0, np.nan)
    )

    # (f) Lowest low in the window ending on the index date.
    candidates["long_lower_at_window_low_date"] = interpolate_line(
        candidates["long_start_date"],
        candidates["date"],
        candidates["long_lower_line_start_y"],
        candidates["long_lower_line_end_y"],
        candidates["window_low_date"],
    )

    candidates["lowest_window_low_to_long_lower_ratio"] = candidates["window_low"].div(
        candidates["long_lower_at_window_low_date"].replace(0, np.nan)
    )

    # (g) Lowest close in the window ending on the index date.
    candidates["long_lower_at_window_close_date"] = interpolate_line(
        candidates["long_start_date"],
        candidates["date"],
        candidates["long_lower_line_start_y"],
        candidates["long_lower_line_end_y"],
        candidates["window_close_low_date"],
    )

    candidates["lowest_window_close_to_long_lower_ratio"] = candidates["window_close_low"].div(
        candidates["long_lower_at_window_close_date"].replace(0, np.nan)
    )

    # (h) Highest high in the window ending on short_start_date.
    candidates["long_upper_at_window_high_date"] = interpolate_line(
        candidates["long_start_date"],
        candidates["date"],
        candidates["long_upper_line_start_y"],
        candidates["long_upper_line_end_y"],
        candidates["short_start_window_high_date"],
    )

    candidates["short_start_highest_window_high_to_long_upper_ratio"] = candidates["short_start_window_high"].div(
        candidates["long_upper_at_window_high_date"].replace(0, np.nan)
    )

    # (i) Highest close in the window ending on short_start_date.
    candidates["long_upper_at_window_close_high_date"] = interpolate_line(
        candidates["long_start_date"],
        candidates["date"],
        candidates["long_upper_line_start_y"],
        candidates["long_upper_line_end_y"],
        candidates["short_start_window_close_high_date"],
    )

    candidates["short_start_highest_window_close_to_long_upper_ratio"] = candidates["short_start_window_close_high"].div(
        candidates["long_upper_at_window_close_high_date"].replace(0, np.nan)
    )

    # Return regression parameters and metrics, excluding intermediates.
    return candidates[output_columns].reset_index(drop=True)


def filter_regression_candidates(
    candidate_df: pd.DataFrame,
    parameters: Mapping[str, int | float] | None = None,
    # **overrides: int | float,
) -> pd.DataFrame:
    """Filter regression candidates using configurable criteria."""

    DEFAULT_FILTER_PARAMETERS = {
        "min_long_days": 270,
        "max_long_days": 1460,
        "min_short_days": 15,
        "max_short_days": 90,
        "max_short_fraction": 0.5,
        "min_long_slope": 0.0,
        "min_long_r": 0.7,
        "max_short_slope": 0.0,
        "min_short_r": 0.7,
        "max_short_stddev_ratio": 1.0,
        "short_start_touch_tolerance": 0.05,
        "upper_breach_tolerance": 0.1,
        "long_index_touch_tolerance": 0.05,
        "lower_breach_tolerance": 0.1,
    }

    # Combine defaults, dictionary values, and keyword overrides.
    filters = DEFAULT_FILTER_PARAMETERS.copy()

    if parameters is not None:
        filters.update(parameters)

    # filters.update(overrides)

    # unknown_parameters = set(filters) - set(DEFAULT_FILTER_PARAMETERS)

    # if unknown_parameters:
    #     raise ValueError(f"Unknown filter parameters: {sorted(unknown_parameters)}")

    # Required columns from the candidate dataframe.
    required_columns = [
        "date",
        "long_start_date",
        "short_start_date",
        "long_k",
        "long_slope",
        "long_r_value",
        "long_stddev",
        "long_upper_line_start_y",
        "long_upper_line_end_y",
        "long_lower_line_end_y",
        "short_k",
        "short_slope",
        "short_r_value",
        "short_line_start_y",
        "short_stddev",
        "low_to_long_lower_ratio",
        "close_to_long_lower_ratio",
        "short_to_long_stddev_ratio",
        "lowest_window_low_to_long_lower_ratio",
        "lowest_window_close_to_long_lower_ratio",
        "short_start_highest_window_high_to_long_upper_ratio",
        "short_start_highest_window_close_to_long_upper_ratio",
    ]

    output_columns = [
        "symbol",
        "date",
        "long_start_date",
        "short_start_date",
        "long_k",
        "long_n",
        "long_slope",
        "long_r_value",
        "long_stddev",
        "long_line_start_y",
        "long_line_end_y",
        "long_upper_line_start_y",
        "long_upper_line_end_y",
        "long_lower_line_start_y",
        "long_lower_line_end_y",
        "short_k",
        "short_n",
        "short_slope",
        "short_r_value",
        "short_stddev",
        "short_line_start_y",
        "short_line_end_y",
        "short_upper_line_start_y",
        "short_upper_line_end_y",
        "short_lower_line_start_y",
        "short_lower_line_end_y",
        "short_fraction",
        "low_to_long_lower_ratio",
        "close_to_long_lower_ratio",
        "short_to_long_stddev_ratio",
        "short_start_high_to_long_upper_ratio",
        "short_start_close_to_long_upper_ratio",
        "lowest_window_low_to_long_lower_ratio",
        "lowest_window_close_to_long_lower_ratio",
        "short_start_highest_window_high_to_long_upper_ratio",
        "short_start_highest_window_close_to_long_upper_ratio",
    ]

    missing_columns = set(required_columns) - set(candidate_df.columns)

    if missing_columns:
        raise ValueError(f"Missing candidate columns: {sorted(missing_columns)}")

    candidates = candidate_df.copy()

    candidates["date"] = pd.to_datetime(candidates["date"])
    candidates["long_start_date"] = pd.to_datetime(candidates["long_start_date"])
    candidates["short_start_date"] = pd.to_datetime(candidates["short_start_date"])

    # 1. Long and short regression lengths.
    mask = candidates["long_k"].between(
        filters["min_long_days"],
        filters["max_long_days"],
    )

    mask &= candidates["short_k"].between(
        filters["min_short_days"],
        filters["max_short_days"],
    )

    # 2. Short regression length relative to long regression length.
    candidates["short_fraction"] = candidates["short_k"].div(candidates["long_k"].replace(0, np.nan))

    mask &= candidates["short_fraction"].le(filters["max_short_fraction"])

    # 3. Regression slope and correlation requirements.
    mask &= candidates["long_slope"].ge(filters["min_long_slope"])

    mask &= candidates["long_r_value"].ge(filters["min_long_r"])

    mask &= candidates["short_slope"].le(filters["max_short_slope"])

    mask &= candidates["short_r_value"].abs().ge(filters["min_short_r"])

    # 4. Standard deviation ratio.
    mask &= candidates["short_to_long_stddev_ratio"].le(filters["max_short_stddev_ratio"])

    # 5. Interpolate the long upper line at short_start_date.
    long_duration = (candidates["date"] - candidates["long_start_date"]).dt.days

    short_start_offset = (candidates["short_start_date"] - candidates["long_start_date"]).dt.days

    fraction = short_start_offset.div(long_duration.replace(0, np.nan))

    long_upper_at_short_start = candidates["long_upper_line_start_y"] + fraction * (
        candidates["long_upper_line_end_y"] - candidates["long_upper_line_start_y"]
    )

    # The short regression's starting fitted price must be close
    # to the long upper line at that same date.
    short_start_ratio = candidates["short_line_start_y"].div(long_upper_at_short_start.replace(0, np.nan))

    mask &= (short_start_ratio - 1).abs() <= filters["short_start_touch_tolerance"]

    # 6. Window high and close must not breach the upper channel
    # beyond the permitted tolerance.
    upper_limit = 1 + filters["upper_breach_tolerance"]

    mask &= candidates["short_start_highest_window_high_to_long_upper_ratio"].le(upper_limit)

    # mask &= candidates[
    #     "short_start_highest_window_close_to_long_upper_ratio"
    # ].le(upper_limit)

    # 7. Index-date low and close must be close to the long lower line.
    index_tolerance = filters["long_index_touch_tolerance"]

    mask &= (candidates["low_to_long_lower_ratio"] - 1).abs() <= index_tolerance

    mask &= (candidates["close_to_long_lower_ratio"] - 1).abs() <= index_tolerance

    # 8. Window low and close must not breach the lower channel
    # beyond the permitted tolerance.
    lower_limit = 1 - filters["lower_breach_tolerance"]

    # mask &= candidates[
    #     "lowest_window_low_to_long_lower_ratio"
    # ].ge(lower_limit)

    mask &= candidates["lowest_window_close_to_long_lower_ratio"].ge(lower_limit)

    return candidates.loc[mask, output_columns].reset_index(drop=True)
