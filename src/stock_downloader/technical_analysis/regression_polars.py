import polars as pl
from scipy.signal import find_peaks
from tqdm.auto import tqdm


def calculate_regression(
    df: pl.DataFrame, k: int, label_col: str = "symbol", date_col: str = "date", value_col: str = "Close"
) -> pl.DataFrame:
    return (
        df.sort([label_col, date_col], descending=[True, True])
        .with_columns(
            pl.col(date_col).dt.epoch(time_unit="d").cast(pl.Int64).alias("_x_raw"),  # Convert the date to ordinal epoch time
            pl.col(value_col).cast(pl.Float64).alias("y"),  # Change the value column to y
            pl.lit(k).alias("k"),  # Add a column for k
        )
        .with_columns(
            (pl.col("_x_raw") - (k - 0)).alias("_x_raw_start")  # Ordinal date minus k is ordinal start
        )
        .with_columns(
            (pl.col("_x_raw") - pl.col("_x_raw_start").min()).cast(pl.Int64).alias("x"),
            (pl.col("_x_raw_start") - pl.col("_x_raw_start").min()).cast(pl.Int64).alias("x_start"),
            (pl.col("_x_raw_start")).cast(pl.Date).alias("START_DATE"),
        )
        .select([label_col, date_col, "START_DATE", value_col, "k", "x", "x_start", "y"])
        .with_columns(
            (pl.col("x").pow(2)).cast(pl.Int64).alias("x2"),
            (pl.col("y").pow(2)).cast(pl.Float64).alias("y2"),
            (pl.col("x") * pl.col("y")).cast(pl.Float64).alias("xy"),
        )
        .with_columns(
            pl.when(pl.col("y").is_not_null()).then(pl.lit(1, dtype=pl.Float64)).otherwise(pl.lit(0, dtype=pl.Float64)).alias("ones"),
        )
        .with_columns(
            pl.col(col)
            .rolling_sum_by(
                date_col,
                window_size=f"{k}d",
                min_samples=5,
                closed="both",
            )
            .over(label_col)
            .alias(f"s_{col}")
            for col in ("x", "y", "x2", "xy", "y2", "ones")
        )
        .rename({"s_ones": "n"})
        .with_columns(
            ((pl.col("n") * pl.col("s_x2")) - (pl.col("s_x").pow(2))).cast(pl.Float64).alias("_vx"),  # First denominator term
            ((pl.col("n") * pl.col("s_y2")) - (pl.col("s_y").pow(2))).cast(pl.Float64).alias("_vy"),  # Second denominator term
            ((pl.col("n") * pl.col("s_xy")) - (pl.col("s_x") * pl.col("s_y"))).cast(pl.Float64).alias("_cxy"),  # Numerator term
        )
        .with_columns(
            pl.when(pl.col("_vx") * pl.col("_vy") > 0)
            .then(pl.col("_cxy") / (pl.col("_vx") * pl.col("_vy")).sqrt())
            .otherwise(None)
            .cast(pl.Float64)
            .alias("R"),
            pl.when(pl.col("_vx") > 0).then(pl.col("_cxy") / pl.col("_vx")).otherwise(None).cast(pl.Float64).alias("SLOPE"),
        )
        .with_columns(
            (((pl.col("_vy") * pl.col("_vx")) - pl.col("_cxy").pow(2)) / (pl.col("n") * pl.col("_vx"))).cast(pl.Float64).alias("ssres"),
        )
        .with_columns(
            (pl.col("ssres") / (pl.col("n") - pl.lit(2))).sqrt().alias("STD_DEV"),
            ((pl.col("s_y") / pl.col("n")) - (pl.col("SLOPE") * (pl.col("s_x") / pl.col("n")))).cast(pl.Float64).alias("INTERCEPT"),
        )
        .with_columns(
            (pl.col("SLOPE") * pl.col("x_start") + pl.col("INTERCEPT")).cast(pl.Float64).alias("LINE_START_Y"),
            (pl.col("SLOPE") * pl.col("x") + pl.col("INTERCEPT")).cast(pl.Float64).alias("LINE_END_Y"),
            pl.col("n").cast(pl.Int32).alias("N"),
        )
        .select(
            [
                label_col,
                date_col,
                "START_DATE",
                #  value_col,
                "k",
                "N",
                "R",
                "SLOPE",
                "STD_DEV",
                #  'INTERCEPT',
                "LINE_START_Y",
                "LINE_END_Y",
            ]
        )
        .with_columns(
            # pl.col(value_col).cast(pl.Float32),
            pl.col("R").cast(pl.Float32),
            pl.col("SLOPE").cast(pl.Float32),
            pl.col("STD_DEV").cast(pl.Float32),
            # pl.col('INTERCEPT').cast(pl.Float32),
            pl.col("LINE_START_Y").cast(pl.Float32),
            pl.col("LINE_END_Y").cast(pl.Float32),
        )
    ).drop_nulls()


def _peaks_and_valleys(df_: pl.DataFrame, prominance_multiplier: float, peak_distance: int, r_min: float) -> pl.DataFrame:
    r = df_["R"].to_numpy()
    prominence = prominance_multiplier * (r.max() - r.min())

    peaks, _ = find_peaks(r, distance=peak_distance, prominence=prominence)
    valleys, _ = find_peaks(-r, distance=peak_distance, prominence=prominence)

    return pl.concat(
        [
            df_.gather(list(peaks)).filter(pl.col("R") >= r_min),
            df_.gather(list(valleys)).filter(pl.col("R") <= -r_min),
        ]
    )


def _min_and_max(df_: pl.DataFrame) -> pl.DataFrame:
    return pl.concat(
        [df_.sort(["R", "k"], descending=[True, True]).head(1), df_.sort(["R", "k"], descending=[False, True]).head(1)]
    ).unique(keep="first")


def run_polars_regression(
    df: pl.DataFrame,
    min_days: int = 20,
    max_days: int = 1460,
    r_min: float = 0.6,
    prominence_multiplier: float = 0.0001,
    peak_distance: int = 60,
    label_col: str = "symbol",
    date_col: str = "Date",
    regression_date_col: str = "START_DATE",
    value_col: str = "Close",
    stddev_multiplier: float = 2.0,
) -> pl.DataFrame:

    results: list[pl.DataFrame] = []
    # tmp_folder = Path("D:/stocks/output/tmp/")

    for symbol, symbol_price_df in tqdm(df.group_by("symbol", maintain_order=True)):
        # print("symbol: ", symbol[0])
        parts: list[pl.DataFrame] = []
        for k in range(min_days, max_days + 1):
            frame_k = calculate_regression(df=symbol_price_df, k=k, label_col=label_col, date_col=date_col, value_col=value_col)
            parts.append(frame_k)

        final_df = pl.concat(parts, rechunk=False).sort([label_col, date_col, "k"], descending=[True, True, False])  # .to_pandas()
        # final_df.write_parquet(file=tmp_folder / f'{symbol[0]}__regression.parquet', compression='brotli')
        all_peaks_and_valleys_df = (
            final_df.sort([label_col, regression_date_col])
            .group_by([date_col], maintain_order=True)
            .map_groups(
                lambda df: _peaks_and_valleys(df_=df, prominance_multiplier=prominence_multiplier, peak_distance=peak_distance, r_min=r_min)
            )
            .sort(label_col, descending=True)
        )
        results.append(all_peaks_and_valleys_df)
        if all_peaks_and_valleys_df.is_empty():
            all_min_and_max_df = (
                final_df.sort([label_col, regression_date_col])
                .group_by([date_col], maintain_order=True)
                .map_groups(_min_and_max)
                .sort(label_col, descending=True)
            )

            results.append(all_min_and_max_df)
    results_df = (
        pl.concat(results, rechunk=False)
        .unique(keep="first")
        .sort([label_col, date_col, "k"], descending=[False, True, False])
        .with_columns(
            (pl.col("LINE_START_Y") + pl.col("STD_DEV") * stddev_multiplier).alias("UPPER_LINE_START_Y"),
            (pl.col("LINE_END_Y") + pl.col("STD_DEV") * stddev_multiplier).alias("UPPER_LINE_END_Y"),
            (pl.col("LINE_START_Y") - pl.col("STD_DEV") * stddev_multiplier).alias("LOWER_LINE_START_Y"),
            (pl.col("LINE_END_Y") - pl.col("STD_DEV") * stddev_multiplier).alias("LOWER_LINE_END_Y"),
        )
    )

    regression_means = mean_close_per_regression(regression_df=results_df, prices_df=df)
    return results_df.with_columns(pl.Series(name="regression_mean", values=regression_means).alias("regression_mean"))


def parse_dates(df: pl.DataFrame, *cols: str) -> pl.DataFrame:
    """Cast date-like columns to pl.Date, whether they're strings or already datetime."""
    exprs = []
    for c in cols:
        dtype = df.schema[c]
        if dtype == pl.Date:
            continue
        exprs.append((pl.col(c).str.to_date() if dtype == pl.Utf8 else pl.col(c).cast(pl.Date)).alias(c))
    return df.with_columns(exprs) if exprs else df


def mean_close_per_regression(regression_df: pl.DataFrame, prices_df: pl.DataFrame):
    """Mean close price over [start_date, date] for every regression_df row.

    Same approach as the pandas version: one cumulative sum/count of close per
    symbol, then a join_asof lookup per row's two endpoints instead of a
    per-row date-range filter - O((n + m) log(n + m)) total, no Python loop.
    """
    regression_df = parse_dates(regression_df, "Date", "START_DATE")
    prices = (
        parse_dates(prices_df, "Date")
        .select(["symbol", "Date", "Close"])
        .sort(["symbol", "Date"])
        .with_columns(
            pl.col("Close").cum_sum().over("symbol").alias("cum_sum"),
            pl.col("Close").cum_count().over("symbol").alias("cum_count"),
        )
        .with_columns(
            (pl.col("cum_sum") - pl.col("Close")).alias("prev_sum"),
            (pl.col("cum_count") - 1).alias("prev_count"),
        )
        .sort("Date")  # join_asof needs the "on" column sorted overall, not just per symbol
    )

    reg = regression_df.select("symbol", "Date", "START_DATE").with_row_index("row_id")

    end = (
        reg.select("row_id", "symbol", "Date")
        .sort("Date")
        .join_asof(prices.select("symbol", "Date", "cum_sum", "cum_count"), on="Date", by="symbol", strategy="backward")
    )

    # backward-match start_date against every price date: if start_date IS a
    # trading day, subtract the state from strictly before it (prev_*), so
    # start_date's own close stays in the range; if start_date ISN'T a trading
    # day (weekend/holiday), the match lands on the trading day just before
    # it, and we must subtract that day's INCLUSIVE state (cum_*), or its
    # close would wrongly leak into the range.
    price_dates = prices.with_columns(pl.col("Date").alias("matched_date"))
    start = (
        reg.select("row_id", "symbol", "START_DATE")
        .rename({"START_DATE": "Date"})
        .sort("Date")
        .join_asof(
            price_dates.select("symbol", "Date", "matched_date", "cum_sum", "cum_count", "prev_sum", "prev_count"),
            on="Date",
            by="symbol",
            strategy="backward",
        )
        .with_columns((pl.col("matched_date") == pl.col("Date")).alias("is_exact"))
        .with_columns(
            pl.when(pl.col("is_exact")).then(pl.col("prev_sum")).otherwise(pl.col("cum_sum")).alias("sub_sum"),
            pl.when(pl.col("is_exact")).then(pl.col("prev_count")).otherwise(pl.col("cum_count")).alias("sub_count"),
        )
    )

    out = (
        end.join(start.select("row_id", "sub_sum", "sub_count"), on="row_id")
        .fill_null(0)
        .with_columns(((pl.col("cum_sum") - pl.col("sub_sum")) / (pl.col("cum_count") - pl.col("sub_count"))).alias("mean_close"))
        .sort("row_id")
    )
    return out["mean_close"].to_numpy()
