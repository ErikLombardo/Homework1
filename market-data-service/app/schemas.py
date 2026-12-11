from datetime import date
from decimal import Decimal

from pydantic import BaseModel, ConfigDict


class WatchlistCreate(BaseModel):
    user_id: int
    symbol: str


class WatchlistOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    user_id: int
    symbol: str
    days_loaded: int


class DailyBarOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    symbol: str
    date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int


class AveragePriceOut(BaseModel):
    symbol: str
    requested_days: int
    actual_days_used: int
    average_close: Decimal