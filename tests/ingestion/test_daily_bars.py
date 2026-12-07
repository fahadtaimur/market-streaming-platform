"""Unit tests for msp.ingestion.daily_bars. Storage is a temporary folder; the loader is mocked."""

from datetime import date
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest

from msp.ingestion.daily_bars import get_fetch_start, is_complete, update_daily_bars
from msp.storage.parquet_storage import ParquetPriceStorage

BAR_DATE = date(2026, 11, 25)
HISTORY_START = date(2022, 1, 1)


def _bar(close: float, fetched_at: str) -> pd.DataFrame:
    """One AAPL bar for BAR_DATE, fetched at ``fetched_at`` (New York time)."""
    return pd.DataFrame(
        {
            "symbol": ["AAPL"],
            "timestamp": [pd.Timestamp(BAR_DATE, tz="UTC")],
            "open": [100.0],
            "high": [101.0],
            "low": [99.0],
            "close": [close],
            "volume": [1000],
            "fetched_at": [pd.Timestamp(fetched_at, tz="America/New_York")],
        }
    )


@pytest.fixture
def store(tmp_path: Path) -> ParquetPriceStorage:
    return ParquetPriceStorage(base_path=tmp_path)


@pytest.mark.parametrize(
    "fetched_at, expected",
    [
        (pd.Timestamp("2026-11-25 11:00", tz="America/New_York"), False),
        (pd.Timestamp("2026-11-25 16:00", tz="America/New_York"), True),
        (pd.Timestamp("2026-11-26 08:00", tz="America/New_York"), True),
        # 16:00 UTC is 11:00 in New York: before the close
        (pd.Timestamp("2026-11-25 16:00", tz="UTC"), False),
    ],
)
def test_is_complete_compares_against_new_york_close(
    fetched_at: pd.Timestamp, expected: bool
):
    assert is_complete(BAR_DATE, fetched_at) is expected


def test_get_fetch_start_new_symbol_uses_history_start(store: ParquetPriceStorage):
    assert get_fetch_start("AAPL", store, HISTORY_START) == HISTORY_START


def test_get_fetch_start_complete_bar_starts_next_day(store: ParquetPriceStorage):
    store.write(_bar(close=101.0, fetched_at="2026-11-25 21:00"))
    assert get_fetch_start("AAPL", store, HISTORY_START) == date(2026, 11, 26)


def test_get_fetch_start_incomplete_bar_refetches_same_day(store: ParquetPriceStorage):
    store.write(_bar(close=100.5, fetched_at="2026-11-25 11:00"))
    assert get_fetch_start("AAPL", store, HISTORY_START) == BAR_DATE


def test_update_daily_bars_replaces_incomplete_bar(store: ParquetPriceStorage):
    store.write(_bar(close=100.5, fetched_at="2026-11-25 11:00"))

    final_bar = pd.DataFrame(
        {
            "open": [100.0],
            "high": [102.0],
            "low": [99.0],
            "close": [101.8],
            "volume": [5000],
            "symbol": ["AAPL"],
        },
        index=pd.Index([BAR_DATE], name="date"),
    )
    with patch(
        "msp.ingestion.daily_bars.get_historical_equity_price", return_value=final_bar
    ) as mock_fetch:
        update_daily_bars(["AAPL"], store, end_date=BAR_DATE)

    assert mock_fetch.call_args.kwargs["start_date"] == BAR_DATE
    stored = store.read(symbol="AAPL")
    assert len(stored) == 1
    assert stored.loc[0, "close"] == 101.8


def test_update_daily_bars_skips_failing_symbol(store: ParquetPriceStorage):
    good_bar = pd.DataFrame(
        {
            "open": [100.0],
            "high": [102.0],
            "low": [99.0],
            "close": [101.8],
            "volume": [5000],
            "symbol": ["AAPL"],
        },
        index=pd.Index([BAR_DATE], name="date"),
    )

    def fetch(symbol, **kwargs):
        if symbol == "BAD":
            raise RuntimeError("provider error")
        return good_bar

    with patch(
        "msp.ingestion.daily_bars.get_historical_equity_price", side_effect=fetch
    ):
        update_daily_bars(["BAD", "AAPL"], store, end_date=BAR_DATE)

    assert not store.exists(symbol="BAD")
    assert len(store.read(symbol="AAPL")) == 1
