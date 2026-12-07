"""Incremental daily-bar ingestion: fetch only the bars storage is missing."""

import logging
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from openbb_core.provider.utils.errors import EmptyDataError

from msp.ingestion.historical import get_historical_equity_price, to_price_bars
from msp.storage.storage import PriceStorage

logger = logging.getLogger(__name__)

MARKET_TZ = ZoneInfo("America/New_York")
MARKET_CLOSE = time(hour=16, minute=0)


def is_complete(bar_date: date, fetched_at: pd.Timestamp) -> bool:
    """Return True if the daily bar was fetched at or after that day's market close."""
    close = datetime.combine(date=bar_date, time=MARKET_CLOSE, tzinfo=MARKET_TZ)
    return fetched_at >= close


def get_fetch_start(symbol: str, storage: PriceStorage, history_start: date) -> date:
    """
    Return the first day to fetch for ``symbol``.

    New symbols start at ``history_start``. Otherwise start the day after the
    latest stored bar, unless that bar was fetched before the close, in which
    case re-fetch it.
    """
    latest_date = storage.get_latest_date(symbol)
    if latest_date is None:
        return history_start

    last_bar = storage.read(symbol=symbol, start_date=latest_date, end_date=latest_date)
    if is_complete(latest_date, last_bar["fetched_at"].iloc[0]):
        return latest_date + timedelta(days=1)

    logger.info("re-fetching incomplete %s bar for %s", symbol, latest_date)
    return latest_date


def update_daily_bars(
    symbols: list[str],
    storage: PriceStorage,
    end_date: date,
    history_start: date = date(2022, 1, 1),
) -> None:
    """
    Fetch the daily bars each symbol is missing and write them to ``storage``.

    Each bar is stamped with ``fetched_at`` so a bar fetched mid-session can be
    recognised as incomplete and re-fetched on the next run.

    Args:
        symbols: Ticker symbols to update.
        storage: Destination for the bars.
        end_date: Last day to fetch.
        history_start: First day to fetch for symbols not yet in storage.
    """
    for symbol in symbols:
        start_date = get_fetch_start(symbol, storage, history_start)
        if start_date > end_date:
            continue
        try:
            raw = get_historical_equity_price(
                symbol, start_date=start_date, end_date=end_date
            )
        except EmptyDataError:
            logger.debug(
                "no new bars for %s between %s and %s", symbol, start_date, end_date
            )
            continue
        except Exception:
            logger.warning("failed to fetch bars for %s", symbol, exc_info=True)
            continue
        bars = to_price_bars(raw).assign(fetched_at=pd.Timestamp.now(tz="UTC"))
        storage.write(bars)
