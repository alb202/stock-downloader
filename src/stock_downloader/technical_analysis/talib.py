from functools import reduce

from pandas import DataFrame, Series, concat
from tqdm.auto import tqdm

import talib as ta
from stock_downloader.utilities import downcast_numeric_columns


def run_talib_functions(df: DataFrame, functions: list[dict], pattern_columns: list[str], pattern_col_scaler: float = 1) -> DataFrame:
    # Store each function's result dataframe

    input_map = {
        "open": df["Open"],
        "high": df["High"],
        "low": df["Low"],
        "close": df["Close"],
        "volume": df["Volume"],
        "real": df["Close"],
    }

    results = []

    for function_set in functions:
        func_name = next(iter(function_set.keys()))
        params = function_set.get(func_name)

        try:
            func = getattr(ta, func_name)
        except AttributeError as e:
            print(f"Invalid talib function: {e}")
            continue
        # sig = inspect.signature(func)
        # params = sig.parameters
        param_value_list = []
        try:
            # Build argument list for this TA-Lib function
            args = {}
            # print(func, params)
            for pname in params:
                if pname in input_map:
                    args[pname] = input_map[pname]
                else:
                    args[pname] = params.get(pname)
                    param_value_list.append(str(params.get(pname)))
                # elif sig.parameters[pname].default != inspect.Parameter.empty:
                #     args[pname] = sig.parameters[pname].default
                # else:
                #     raise ValueError(f"Missing required input: {pname}")

            # Call the function
            output = func(**args)

            # Handle single or multiple outputs
            if isinstance(output, Series) and len(param_value_list) == 0:
                df_out = output.rename(f"{func_name}").to_frame()
            elif isinstance(output, Series):
                df_out = output.rename(f"{func_name}_{'_'.join(param_value_list)}").to_frame()
            elif isinstance(output, tuple):
                df_out = concat([s.rename(f"{func_name}_{'_'.join(param_value_list)}__{i + 1}") for i, s in enumerate(output)], axis=1)
            elif isinstance(output, DataFrame):
                df_out = output.rename(columns=lambda c: f"{func_name}_{c}")
            else:
                continue  # skip unsupported outputs

            # Add Date and symbol
            df_out["Date"] = df["Date"]
            df_out["symbol"] = df["symbol"]
            df_out = df_out.set_index(["Date", "symbol"])

            results.append(df_out)

        except (ValueError, Exception) as e:
            print(f"# Skipped {func_name}: {e}")

    # Merge all results into a single DataFrame

    if results:
        final_df = reduce(lambda left, right: left.join(right, how="outer"), results)
    else:
        final_df = DataFrame()

    for col in final_df.columns:
        if col in pattern_columns:
            final_df[col] = final_df[col] / pattern_col_scaler

    # Show the final result
    return final_df.dropna(how="all", axis=1)  # .dropna(how='any', axis=0)


def run_custom_ta(df: DataFrame, functions: list[dict]) -> DataFrame:
    # Store each function's result dataframe
    results: list = []
    # print(f"Running custom TA for symbol {df.symbol.iloc[0]}")
    for function_set in functions:
        output_name = function_set.get("output")
        func = function_set.get("func")
        join_columns = [] if "join_columns" not in function_set.keys() else function_set.get("join_columns")
        args = {k: df[v] for k, v in function_set.get("columns").items()}
        index_columns = ["Date", "symbol"]
        try:
            # Call the function
            output = func(**args)

            if isinstance(output, Series) and isinstance(output_name, list):
                raise ValueError(f"This function {func.__name__} returned a Series, but the output columns are a list {output_name}.")

            if isinstance(output, DataFrame) and isinstance(output_name, str):
                raise ValueError(f"This function {func.__name__} returned a DataFrame, but the output column is a string {output_name}.")

            if isinstance(output, Series):
                df_out = output.rename(output_name).to_frame()  # If the output is a series, convert it to a dataframe
            else:
                df_out = output.loc[:, output_name]  # If the output is already dataframe, select the output series

            # print("df_out0", df_out)

            # Add Date and symbol
            df_out["Date"] = df["Date"].to_numpy()
            df_out["symbol"] = df["symbol"].to_numpy()
            # print("df_out1", df_out)
            for col in join_columns:  # If additional columns are needed for joining results, add them to the index here
                df_out[col] = df[col]
                index_columns.append(col)
            df_out = df_out.set_index(index_columns)
            # print("df_out2", df_out)
            results.append(df_out)

        except (ValueError, Exception) as e:
            print(f"# Skipped column {output_name}: {e}")

    # # Merge all results into a single DataFrame
    if results:
        final_df = reduce(lambda left, right: left.join(right, how="outer"), results)
    else:
        final_df = DataFrame()

    # Sort and return the final result
    return final_df.dropna(how="all", axis=1)  # .dropna(how='any', axis=0)


def concatenate_ta_results(dfs: list[DataFrame], symbol_col: str = "symbol", date_col: str = "Date") -> DataFrame:
    df = concat(dfs, axis=0).sort_values([symbol_col, date_col]).reset_index(drop=False)
    df = downcast_numeric_columns(df)
    return df


def run_all_talib(data_df: DataFrame, functions: list[dict], pattern_columns: list[str]) -> DataFrame:
    results = [
        run_talib_functions(df=df[1], functions=functions, pattern_columns=pattern_columns) for df in tqdm(data_df.groupby("symbol"))
    ]
    return concatenate_ta_results([i for i in results if i is not None])


def run_all_custom_ta(data_df: DataFrame, functions: list[dict]) -> DataFrame:
    results = [run_custom_ta(df=df[1], functions=functions) for df in tqdm(data_df.groupby("symbol"))]
    return concatenate_ta_results([i for i in results if i is not None])
