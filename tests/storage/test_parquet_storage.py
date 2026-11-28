"""Tests for ParquetPriceStorage"""

import pytest
import pandas as pd

from msp.storage.parquet_storage import ParquetPriceStorage
from tests.helpers import assert_valid_dataframe


SYMBOL = "AAPL"
SYMBOLS = ["AAPL", "MSFT"]
START_DATE = "2026-01-01"
END_DATE = "2026-01-31"
EXPECTED_COLUMNS = {
    "open",
    "high",
    "low",
    "close",
    "volume",
    "timestamp",
    "symbol",
}


def test_parquet_write_single_symbol(
    store: ParquetPriceStorage, sample_bars_single: pd.DataFrame
):
    store.write(df=sample_bars_single)
    df = store.read(symbol=SYMBOL)
    assert_valid_dataframe(df, EXPECTED_COLUMNS)
    assert len(df) == 3


def test_parquet_write_multi_symbol(
    store: ParquetPriceStorage, sample_bars_multi: pd.DataFrame
):
    store.write(df=sample_bars_multi)
    df = store.read_many(symbols=SYMBOLS)
    assert_valid_dataframe(df, EXPECTED_COLUMNS)
    assert set(df["symbol"]) == set(SYMBOLS)
    assert len(df) == 3


def test_parquet_read_single_symbol_with_time_window(
    store: ParquetPriceStorage, sample_bars_single: pd.DataFrame
):
    store.write(df=sample_bars_single)
    df = store.read(symbol=SYMBOL, start_date=START_DATE, end_date=END_DATE)
    assert_valid_dataframe(df, EXPECTED_COLUMNS)
    assert len(df) == 2


def test_parquet_read_multi_symbol_with_time_window(
    store: ParquetPriceStorage, sample_bars_multi: pd.DataFrame
):
    store.write(df=sample_bars_multi)
    df = store.read_many(symbols=SYMBOLS, start_date=START_DATE, end_date=END_DATE)
    assert_valid_dataframe(df, EXPECTED_COLUMNS)
    assert len(df) == 2


def test_parquet_delete(store: ParquetPriceStorage, sample_bars_single: pd.DataFrame):
    store.write(df=sample_bars_single)
    assert store.exists(symbol=SYMBOL)
    store.delete(symbol=SYMBOL)
    assert not store.exists(symbol=SYMBOL)
    assert store.read(symbol=SYMBOL).empty


def test_parquet_write_twice_does_not_duplicate(
    store: ParquetPriceStorage, sample_bars_single: pd.DataFrame
):
    store.write(df=sample_bars_single)
    store.write(df=sample_bars_single)
    assert len(store.read(symbol=SYMBOL)) == len(sample_bars_single)


def test_parquet_overlapping_write_adds_only_new_bars(
    store: ParquetPriceStorage, sample_bars_single: pd.DataFrame
):
    store.write(df=sample_bars_single)
    last_bar = sample_bars_single.tail(1)
    new_bar = last_bar.assign(timestamp=pd.Timestamp("2026-02-02", tz="UTC"))
    store.write(df=pd.concat([last_bar, new_bar]))
    assert len(store.read(symbol=SYMBOL)) == len(sample_bars_single) + 1


def test_parquet_rewrite_replaces_existing_bar(
    store: ParquetPriceStorage, sample_bars_single: pd.DataFrame
):
    store.write(df=sample_bars_single)
    revised = sample_bars_single.tail(1).assign(close=999.0)
    store.write(df=revised)

    stored = store.read(symbol=SYMBOL)
    assert len(stored) == len(sample_bars_single)
    assert stored["close"].iloc[-1] == 999.0


@pytest.mark.integration
def test_intraday_bars_write_and_read(store: ParquetPriceStorage):
    from msp.ingestion.historical import get_intraday_equity_bars

    df = get_intraday_equity_bars(
        symbols="AAPL",
        start_date="2026-01-02",
        end_date="2026-01-02",
    )
    store.write(df)
    result = store.read(symbol="AAPL", start_date="2026-01-02", end_date="2026-01-02")

    assert not result.empty
    assert set(result["symbol"].unique()) == {"AAPL"}
    store.delete(symbol="AAPL")
    assert not store.exists(symbol="AAPL")
