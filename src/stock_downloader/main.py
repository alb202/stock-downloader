#!/usr/bin/env python3

import duckdb
import polars as pl
from loguru import logger

# from pandas import DataFrame, concat
from stock_downloader.data.index_symbols import GetIndexSymbols
from stock_downloader.data.listed_symbols import StockSymbolDownloader
from stock_downloader.data.loaders import load_config, load_mappings
from stock_downloader.data.nasdaq import NasdaqDownloader
from stock_downloader.data.select_symbols import select_symbols, symbolLists
from stock_downloader.data.yfinance_batch import YahooFinanceBatchDownloader
from stock_downloader.data.yfinance_info import YahooFinanceTickerInfo
from stock_downloader.data.yfinance_price import YahooFinancePriceHistory
from stock_downloader.database.db import check_database, write_table
from stock_downloader.schemas.equity_info import equity_info_schema
from stock_downloader.schemas.etf_info import etf_info_schema
from stock_downloader.schemas.heikin_ashi import heikin_ashi_schema
from stock_downloader.schemas.indicies import indicies_schema
from stock_downloader.schemas.ma_future import ma_future_schema
from stock_downloader.schemas.nasdaq_symbols import nasdaq_symbols_schema
from stock_downloader.schemas.obv_macd import obv_macd_schema
from stock_downloader.schemas.other_symbols import other_symbols_schema
from stock_downloader.schemas.price import price_schema
from stock_downloader.schemas.regression import regression_schema
from stock_downloader.schemas.regression_indicators import regression_indicators_schema
from stock_downloader.schemas.regression_events import regression_events_schema

# from stock_downloader.schemas.regression_indicators_ma import regression_indicators_ma_schema
from stock_downloader.schemas.ta__change import ta__change_schema
from stock_downloader.schemas.ta__ma_ratio import ta__ma_ratio_schema
from stock_downloader.schemas.talib import talib_schema

# from stock_downloader.technical_analysis.regression import run_all_regression
from stock_downloader.technical_analysis.regression_polars import run_polars_regression
from stock_downloader.technical_analysis.ta_definitions import (
    custom_ta_sets__change_ratio,
    custom_ta_sets__future,
    custom_ta_sets__heikin_ashi,
    custom_ta_sets__ma_ratio,
    custom_ta_sets__obv_macd,
    custom_ta_sets__regression_channel,
    # custom_ta_sets__regression_channel_ma,
    pattern_columns,
    talib_functions,
)

from stock_downloader.technical_analysis.regression_events import find_regression_candidates, filter_regression_candidates


# from stock_downloader.data.yfinance_sectors import YahooFinanceSectorInfo
from stock_downloader.technical_analysis.talib import (
    run_all_custom_ta,
    run_all_talib,
)
from stock_downloader.utilities import rename_and_select_columns, validate_folder


def main(sample_num: float | None = None, config: str | None = None):
    logger.info("Running Stock Downloader!")

    logger.info("Load the configuration file")
    config = load_config(file_path=config)

    logger.info("Load the data column mapping file")
    column_mappings = load_mappings(name="columns")

    logger.info("Validate the output and database folders")
    output_folder = validate_folder(path=config.get("data").get("output_folder"))
    db_folder = validate_folder(path=config.get("database").get("database_folder"))

    logger.info("Check database connection")
    if not check_database(db_path=db_folder / f"{config.get('database').get('database_name')}.db"):
        raise ConnectionError("Unable to connect to the database. Please check the database path and try again.")

    logger.info("Retrieve the symbol files")
    # sector_data = YahooFinanceSectorInfo()
    nasdaq_symbols_df = NasdaqDownloader().df
    other_symbols_df = StockSymbolDownloader().df
    index_symbols_df = GetIndexSymbols().df

    logger.info("Rename and select the symbol tables")
    nasdaq_symbols_df = rename_and_select_columns(df=nasdaq_symbols_df, mappings=column_mappings.get("nasdaq_symbols"))
    other_symbols_df = rename_and_select_columns(df=other_symbols_df, mappings=column_mappings.get("other_symbols"))
    index_symbols_df = rename_and_select_columns(df=index_symbols_df, mappings=column_mappings.get("indicies"))

    # logger.info("Rename and select the sector tables")
    # sector_info_df = rename_and_select_columns(df=sector_data.sector_info, mappings=column_mappings.get("sector_info"))
    # industry_info_df = rename_and_select_columns(df=sector_data.industry_info, mappings=column_mappings.get("industry_info"))
    # sector_etfs_df = rename_and_select_columns(df=sector_data.sector_etfs, mappings=column_mappings.get("sector_etfs"))

    # Validate symbol data
    logger.info("Validate the symbol tables")
    nasdaq_symbols_df = nasdaq_symbols_schema.validate(nasdaq_symbols_df)
    other_symbols_df = other_symbols_schema.validate(other_symbols_df)
    index_symbols_df = indicies_schema.validate(index_symbols_df)

    logger.info("Save symbol tables to temporary files")
    nasdaq_symbols_df.to_parquet(output_folder / "nasdaq_symbols.parquet")
    other_symbols_df.to_parquet(output_folder / "other_symbols.parquet")
    index_symbols_df.to_parquet(output_folder / "index_symbols.parquet")

    logger.info("Load the sector ETF mappings")
    sector_etfs = load_mappings(name="other_symbols").get("sector_etfs")
    market_etfs = load_mappings(name="other_symbols").get("market_etfs")
    technical_etfs = load_mappings(name="other_symbols").get("technical_etfs")
    indicies = load_mappings(name="other_symbols").get("indicies")

    logger.info("Create the equity and etf symbol lists")
    symbol_lists: symbolLists = select_symbols(
        nasdaq_df=nasdaq_symbols_df,
        other_df=other_symbols_df,
        sector_etfs=sector_etfs,
        market_etfs=market_etfs,
        technical_etfs=technical_etfs,
        indicies=indicies,
        index_symbols_df=index_symbols_df,
        get_etfs=config.get("symbols").get("get_etfs"),
        get_market_etfs=config.get("symbols").get("get_market_etfs"),
        get_sector_etfs=config.get("symbols").get("get_sector_etfs"),
        get_technical_etfs=config.get("symbols").get("get_technical_etfs"),
        get_indicies=config.get("symbols").get("get_indicies"),
        get_dowjones=config.get("symbols").get("get_dowjones"),
        get_nasdaq100=config.get("symbols").get("get_nasdaq100"),
        get_sp500=config.get("symbols").get("get_sp500"),
        sample=sample_num,
    )

    logger.info("Create the list of symbols to process")
    watchlist_symbols: list = list(load_mappings(name="other_symbols").get("watchlist").get("watchlist"))
    all_symbols: list = sorted(set(symbol_lists.equity + symbol_lists.etf + watchlist_symbols))

    logger.info(f"Equity symbols to process: {len(symbol_lists.equity)}")
    logger.info(f"ETF symbols to process: {len(symbol_lists.etf)}")
    logger.info(f"Total symbols to process: {len(all_symbols)}")

    logger.info("Use yfinance to get the info and price data for all symbols")
    equity_info = YahooFinanceBatchDownloader(symbols=symbol_lists.equity, path=output_folder, cls=YahooFinanceTickerInfo)
    etf_info = YahooFinanceBatchDownloader(symbols=symbol_lists.etf, path=output_folder, cls=YahooFinanceTickerInfo)
    all_price = YahooFinanceBatchDownloader(symbols=all_symbols, path=output_folder, cls=YahooFinancePriceHistory)

    logger.info("Save equity and etf info and price tables to temporary files")
    equity_info.data.to_parquet(output_folder / "equity_info.parquet", index=False)
    etf_info.data.to_parquet(output_folder / "etf_info.parquet", index=False)
    all_price.data.to_parquet(output_folder / "yahoo_price.parquet", index=False)

    price_df = all_price.data.copy(deep=True)

    # Write to database
    logger.info("Create database connection")
    db = duckdb.connect(db_folder / f"{config.get('database').get('database_name')}.db")

    logger.info("Calculate OBV MACD values")
    # print(price_df)
    obv_macd__df = run_all_custom_ta(data_df=price_df, functions=custom_ta_sets__obv_macd)
    obv_macd__df.to_parquet(output_folder / "obv_macd.parquet", index=False)
    obv_macd__df = rename_and_select_columns(df=obv_macd__df, mappings=column_mappings.get("obv_macd"))
    write_table(db=db, df=obv_macd_schema.validate(obv_macd__df), table="obv_macd")

    logger.info("Calculate Heikin Ashi values")
    # print(price_df)
    heikin_ashi__df = run_all_custom_ta(data_df=price_df, functions=custom_ta_sets__heikin_ashi)
    heikin_ashi__df.to_parquet(output_folder / "heikin_ashi.parquet", index=False)
    heikin_ashi__df = rename_and_select_columns(df=heikin_ashi__df, mappings=column_mappings.get("heikin_ashi"))

    # print(heikin_ashi__df)

    write_table(db=db, df=heikin_ashi_schema.validate(heikin_ashi__df), table="heikin_ashi")

    logger.info("Start regression analysis")

    logger.info("Find best regression lines")
    regression_df = run_polars_regression(
        df=pl.DataFrame(price_df),
        **config.get("regression_polars"),
        # min_days=20,
        # max_days=1460,
        # r_min=0.6,
        # prominence_multiplier=0.0001,
        # peak_distance=50,
        # label_col="symbol",
        # date_col="Date",
        # regression_date_col="START_DATE",
        # value_col="Close",
        # stddev_multiplier=2.0,
    ).to_pandas()
    regression_df.to_parquet(output_folder / "regression_data.parquet", index=False)

    # print(len(regression_df))
    # print(regression_df.head(20))
    # print(regression_df.info())

    # print(len(price_df))
    # print(price_df.head(20))
    # print(price_df.info())

    regression_indicator_data = price_df.merge(regression_df, on=["symbol", "Date"], how="inner")
    # print(len(regression_indicator_data))
    # print(regression_indicator_data.head(20))
    # print(regression_indicator_data.info())

    logger.info("Calculate regression channel relative price positions")
    regression_indicators_df = run_all_custom_ta(data_df=regression_indicator_data, functions=custom_ta_sets__regression_channel)

    # logger.info("Calculate regression moving averages")
    # regression_indicators_ma_df = run_all_custom_ta(data_df=regression_indicators_df, functions=custom_ta_sets__regression_channel_ma)

    # regression_results: list = []
    # regression_indicators_results: list = []
    # regression_indicators_ma_results: list = []

    # for name, regression_config in config.get("regression").items():
    #     logger.info("Find best regression lines")
    #     regression_df_ = run_all_regression(price_df=price_df, regression_config=regression_config).assign(name=name)

    #     logger.info("Calculate regression channel relative price positions")
    #     regression_indicators_df_ = run_all_custom_ta(
    #         data_df=price_df.merge(regression_df_.rename(columns={"date": "Date"}), on=["symbol", "Date"], how="inner"),
    #         functions=custom_ta_sets__regression_channel,
    #     ).assign(name=name)
    #     logger.info("Calculate regression moving averages")
    #     regression_indicators_ma_df_ = run_all_custom_ta(
    #         data_df=regression_indicators_df_, functions=custom_ta_sets__regression_channel_ma
    #     ).assign(name=name)

    #     regression_results.append(regression_df_)
    #     regression_indicators_results.append(regression_indicators_df_)
    #     regression_indicators_ma_results.append(regression_indicators_ma_df_)

    # regression_df: DataFrame = concat(regression_results)
    # regression_indicators_df: DataFrame = concat(regression_indicators_results)
    # regression_indicators_ma_df: DataFrame = concat(regression_indicators_ma_results)

    # regression_df.to_parquet(output_folder / "regression_data.parquet", index=False)
    # regression_indicators_df.to_parquet(output_folder / "regression_indicators.parquet", index=False)
    # regression_indicators_ma_df.to_parquet(output_folder / "regression_indicators_ma.parquet", index=False)

    logger.info("Calculate talib indicators")
    talib__df = run_all_talib(data_df=price_df, functions=talib_functions, pattern_columns=pattern_columns)
    talib__df.to_parquet(output_folder / "ta_talib.parquet")

    logger.info("Calculate custom talib moving averages")
    ta__ma_ratio__df = run_all_custom_ta(
        data_df=price_df.merge(talib__df.rename(columns={"date": "Date"}), on=["symbol", "Date"], how="inner"),
        functions=custom_ta_sets__ma_ratio,
    )
    ta__ma_ratio__df.to_parquet(output_folder / "ta__ma_ratio.parquet", index=False)

    logger.info("Calculate price change values")
    ta__change__df = run_all_custom_ta(data_df=price_df, functions=custom_ta_sets__change_ratio)
    ta__change__df.to_parquet(output_folder / "ta__change.parquet", index=False)

    logger.info("Calculate future price changes")
    ma_future_df = run_all_custom_ta(data_df=price_df, functions=custom_ta_sets__future)
    ma_future_df.to_parquet(output_folder / "ta__future.parquet", index=False)

    # logger.info("Calculate regression channel relative price positions")
    # regression_indicators_df = run_all_custom_ta(
    #     data_df=price_df.merge(regression_df.rename(columns={"date": "Date"}), on=["symbol", "Date"], how="inner"),
    #     functions=custom_ta_sets__regression_channel,
    # )
    # regression_indicators_df.to_parquet(output_folder / "regression_indicators.parquet")

    # logger.info("Calculate regression moving averages")
    # regression_indicators_ma_df = run_all_custom_ta(data_df=regression_indicators_df, functions=custom_ta_sets__regression_channel_ma)
    # regression_indicators_ma_df.to_parquet(output_folder / "regression_indicators_ma.parquet")

    logger.info("Format columns for each dataframe to be added to database")
    price_df = rename_and_select_columns(df=price_df, mappings=column_mappings.get("price"))
    equity_info_df = rename_and_select_columns(df=equity_info.data, mappings=column_mappings.get("equity_info"))
    etf_info_df = rename_and_select_columns(df=etf_info.data, mappings=column_mappings.get("etf_info"))

    talib__df = rename_and_select_columns(df=talib__df, mappings=column_mappings.get("ta__talib"))
    ta__change__df = rename_and_select_columns(df=ta__change__df, mappings=column_mappings.get("ta__change"))
    ta__ma_ratio__df = rename_and_select_columns(df=ta__ma_ratio__df, mappings=column_mappings.get("ta__ma_ratio"))
    ma_future_df = rename_and_select_columns(df=ma_future_df, mappings=column_mappings.get("ma_future"))

    regression_df = rename_and_select_columns(df=regression_df, mappings=column_mappings.get("regression_polars")).sort_values(
        ["symbol", "date", "k"]
    )

    regression_indicators_df = rename_and_select_columns(
        df=regression_indicators_df, mappings=column_mappings.get("regression_indicators")
    ).sort_values(["symbol", "date"])
    # regression_indicators_ma_df = rename_and_select_columns(
    #     df=regression_indicators_ma_df, mappings=column_mappings.get("regression_indicators_ma")
    # ).sort_values(["symbol", "date"])

    logger.info("Find and filter regression events")
    regression_events_df = find_regression_candidates(regression_df=regression_df, price_df=price_df, window_size=10)
    filtered_regression_events_df = (
        filter_regression_candidates(candidate_df=regression_events_df, parameters=config.get("regression_events"))
        .sort_values(["symbol", "date", "long_start_date", "short_r_value"], ascending=[True, True, False, False])
        .drop_duplicates(["symbol", "date"], keep="last")
    )
    filtered_regression_events_df = rename_and_select_columns(
        df=filtered_regression_events_df, mappings=column_mappings.get("regression_events")
    )

    logger.info("Write each dataframe to database")
    write_table(db=db, df=nasdaq_symbols_df, table="nasdaq_symbols")
    write_table(db=db, df=other_symbols_df, table="other_symbols")
    write_table(db=db, df=index_symbols_df, table="indicies")
    write_table(db=db, df=equity_info_schema.validate(equity_info_df), table="equity_info")
    write_table(db=db, df=etf_info_schema.validate(etf_info_df), table="etf_info")
    write_table(db=db, df=price_schema.validate(price_df), table="price")
    write_table(db=db, df=talib_schema.validate(talib__df), table="talib")
    write_table(db=db, df=ta__change_schema.validate(ta__change__df), table="ta__change")
    write_table(db=db, df=ta__ma_ratio_schema.validate(ta__ma_ratio__df), table="ta__ma_ratio")
    write_table(db=db, df=regression_schema.validate(regression_df), table="regression")
    write_table(db=db, df=regression_indicators_schema.validate(regression_indicators_df), table="regression_indicators")
    write_table(db=db, df=regression_events_schema.validate(filtered_regression_events_df), table="regression_events")
    # write_table(db=db, df=regression_indicators_ma_schema.validate(regression_indicators_ma_df), table="regression_indicators_ma")
    write_table(db=db, df=ma_future_schema.validate(ma_future_df), table="ma_future")

    logger.info("Close connection to database")
    db.close()


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Download and process stock market data")
    parser.add_argument("-s", "--sample", type=int, default=None, help="Number of stocks to process for testing")
    parser.add_argument("-c", "--config", type=str, default=None, help="Path to alternative config file")
    args = vars(parser.parse_args())

    main(sample_num=args["sample"], config=args["config"].strip())
